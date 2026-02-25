const { randomUUID } = require("crypto");

let WebSocket = null;
function getWebSocket() {
  if (!WebSocket) {
    WebSocket = require("ws");
  }
  return WebSocket;
}

const PLUGIN_ID = "NexusChat-channel";
const CHANNEL_ID = "nexuschat-channel";

const DEFAULT_HEARTBEAT_MS = 20000;
const DEFAULT_RECONNECT_INITIAL_MS = 2000;
const DEFAULT_RECONNECT_MAX_MS = 30000;
const DEFAULT_RECONNECT_FACTOR = 1.8;
const DEFAULT_RECONNECT_JITTER = 0.25;
const DEFAULT_MAX_QUEUE_SIZE = 500;
const DEFAULT_IDLE_TIMEOUT_MS = 120000;
const DEFAULT_CONNECT_PROBE_TIMEOUT_MS = 2500;
const DEFAULT_WS_PING_MS = 25000;

const DEFAULT_MEDIA_MAX_BYTES = 50 * 1024 * 1024;
const DEFAULT_JOIN_TIMEOUT_MS = 8000;

const runtimes = new Map();
let latestConfig = null;

function pickNumber(value, fallback) {
  const num = Number(value);
  if (!Number.isFinite(num)) return fallback;
  return num;
}

function safeTrim(value) {
  if (value == null) return "";
  return String(value).trim();
}

function normalizeJoinResolveUrl(base) {
  const url = new URL(base);
  if (url.pathname === "/" || url.pathname === "") {
    url.pathname = "/v1/join/resolve";
  }
  return url;
}

function toWsUrl(value) {
  const url = new URL(value);
  if (url.protocol === "https:") url.protocol = "wss:";
  if (url.protocol === "http:") url.protocol = "ws:";
  return url.toString();
}

function jitterDelay(baseMs, jitterRatio) {
  if (!jitterRatio || jitterRatio <= 0) return baseMs;
  const jitterSpan = baseMs * jitterRatio;
  const min = Math.max(0, baseMs - jitterSpan);
  const max = baseMs + jitterSpan;
  return Math.floor(min + Math.random() * (max - min));
}

function computeBackoff(account, attempt) {
  const safeAttempt = Math.max(1, attempt);
  const growth = account.reconnectInitialMs * Math.pow(account.reconnectFactor, safeAttempt - 1);
  const capped = Math.min(account.reconnectMaxMs, growth);
  return jitterDelay(capped, account.reconnectJitter);
}

function classifyDisconnect(meta) {
  const reasonText = String(meta?.reason || "").toLowerCase();
  const code = Number(meta?.code || 0);
  const text = `${reasonText} ${meta?.message || ""}`.toLowerCase();

  if ([1008, 4001, 4003, 4401, 4403].includes(code)) {
    return { recoverable: false, reason: "unauthorized" };
  }

  if (
    text.includes("unauthorized")
    || text.includes("forbidden")
    || text.includes("invalid token")
    || text.includes("invalid signature")
    || text.includes("401")
    || text.includes("403")
  ) {
    return { recoverable: false, reason: "unauthorized" };
  }

  if (text.includes("network") || text.includes("timeout") || text.includes("econn") || code === 1006) {
    return { recoverable: true, reason: "network_error" };
  }

  if (text.includes("idle timeout")) {
    return { recoverable: true, reason: "idle_timeout" };
  }

  return { recoverable: true, reason: "socket_closed" };
}

function getConfigFromApi(api) {
  return (
    latestConfig
    || api?.config?.get?.(PLUGIN_ID)
    || api?.config?.get?.(CHANNEL_ID)
    || api?.config
  );
}

function getAccounts(config) {
  if (!config) return {};
  if (config.joinUrl || config.joinToken) {
    return {
      default: {
        enabled: config.enabled,
        joinUrl: config.joinUrl,
        joinToken: config.joinToken,
        channelId: config.channelId,
        heartbeatMs: config.heartbeatMs,
        reconnectInitialMs: config.reconnectInitialMs,
        reconnectMaxMs: config.reconnectMaxMs,
        reconnectFactor: config.reconnectFactor,
        reconnectJitter: config.reconnectJitter,
        maxQueueSize: config.maxQueueSize,
        idleTimeoutMs: config.idleTimeoutMs,
        connectProbeTimeoutMs: config.connectProbeTimeoutMs,
        wsPingMs: config.wsPingMs,
      },
    };
  }
  if (config.accounts) return config.accounts;
  if (config.channels && config.channels[PLUGIN_ID] && !config.channels[PLUGIN_ID].accounts) {
    return { default: config.channels[PLUGIN_ID] };
  }
  if (config.channels && config.channels[PLUGIN_ID] && config.channels[PLUGIN_ID].accounts) {
    return config.channels[PLUGIN_ID].accounts;
  }
  if (config.channels && config.channels[CHANNEL_ID] && !config.channels[CHANNEL_ID].accounts) {
    return { default: config.channels[CHANNEL_ID] };
  }
  if (config.channels && config.channels[CHANNEL_ID] && config.channels[CHANNEL_ID].accounts) {
    return config.channels[CHANNEL_ID].accounts;
  }
  return {};
}

function resolveAccount(config, accountId) {
  const accounts = getAccounts(config);
  const account = accounts[accountId];
  if (!account) return null;

  const joinUrl = safeTrim(account.joinUrl);
  const joinToken = safeTrim(account.joinToken);
  const hasJoinFlow = Boolean(joinUrl && joinToken);

  return {
    id: accountId,
    enabled: account.enabled !== false,
    configured: hasJoinFlow,
    hasJoinFlow,
    joinUrl,
    joinToken,
    channelId: account.channelId || CHANNEL_ID,
    heartbeatMs: pickNumber(account.heartbeatMs, DEFAULT_HEARTBEAT_MS),
    reconnectInitialMs: pickNumber(account.reconnectInitialMs, DEFAULT_RECONNECT_INITIAL_MS),
    reconnectMaxMs: pickNumber(account.reconnectMaxMs, DEFAULT_RECONNECT_MAX_MS),
    reconnectFactor: pickNumber(account.reconnectFactor, DEFAULT_RECONNECT_FACTOR),
    reconnectJitter: pickNumber(account.reconnectJitter, DEFAULT_RECONNECT_JITTER),
    maxQueueSize: Math.max(1, Math.floor(pickNumber(account.maxQueueSize, DEFAULT_MAX_QUEUE_SIZE))),
    idleTimeoutMs: Math.max(30000, Math.floor(pickNumber(account.idleTimeoutMs, DEFAULT_IDLE_TIMEOUT_MS))),
    connectProbeTimeoutMs: Math.max(500, Math.floor(pickNumber(account.connectProbeTimeoutMs, DEFAULT_CONNECT_PROBE_TIMEOUT_MS))),
    wsPingMs: Math.max(10000, Math.floor(pickNumber(account.wsPingMs, DEFAULT_WS_PING_MS))),
  };
}

function listAccountIds(config) {
  return Object.keys(getAccounts(config));
}

function isAccountConfigured(account) {
  return Boolean(account && account.configured);
}

function safeUrlHost(url) {
  try {
    return new URL(url).host;
  } catch {
    return "invalid-url";
  }
}

function sendEvent(account, runtime, { name, payload, msgId }) {
  runtime.send({
    v: 1,
    type: "event",
    name,
    ts: Date.now(),
    deviceId: account.id,
    sessionId: null,
    msgId: msgId || randomUUID(),
    payload,
  });
}

function collectMediaUrls(payload) {
  const direct = Array.isArray(payload?.mediaUrls) ? payload.mediaUrls : [];
  const fromAttachments = Array.isArray(payload?.attachments)
    ? payload.attachments
      .map((item) => item?.getUrl || item?.url || item?.mediaUrl || null)
      .filter(Boolean)
    : [];
  const merged = [...direct, ...fromAttachments].filter((item) => typeof item === "string" && item.trim());
  return Array.from(new Set(merged));
}

async function probeMediaUrlReachability(api, url, timeoutMs = 8000) {
  const startedAt = Date.now();
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const response = await fetch(url, {
      method: "GET",
      headers: { Range: "bytes=0-0" },
      signal: controller.signal,
    });
    const durationMs = Date.now() - startedAt;
    api?.logger?.info?.(
      `[${CHANNEL_ID}] media probe host=${safeUrlHost(url)} status=${response.status} ms=${durationMs}`
    );
    try {
      response.body?.cancel?.();
    } catch {
      // ignore
    }
    return response.ok;
  } catch (err) {
    const durationMs = Date.now() - startedAt;
    api?.logger?.warn?.(
      `[${CHANNEL_ID}] media probe failed host=${safeUrlHost(url)} ms=${durationMs} err=${String(err)}`
    );
    return false;
  } finally {
    clearTimeout(timer);
  }
}

async function resolveInboundMedia(api, payload) {
  const mediaUrls = collectMediaUrls(payload);
  if (mediaUrls.length === 0) {
    return { mediaUrls: [], reachableUrls: [], mediaPaths: [], mediaTypes: [] };
  }

  const runtime = api?.runtime;
  const fetchRemoteMedia = runtime?.channel?.media?.fetchRemoteMedia;
  const saveMediaBuffer = runtime?.channel?.media?.saveMediaBuffer;

  if (typeof fetchRemoteMedia !== "function" || typeof saveMediaBuffer !== "function") {
    api?.logger?.warn?.(`[${CHANNEL_ID}] media helpers unavailable; fallback to remote URLs`);
    return { mediaUrls, reachableUrls: mediaUrls, mediaPaths: [], mediaTypes: [] };
  }

  const reachableUrls = [];
  const mediaPaths = [];
  const mediaTypes = [];

  for (const url of mediaUrls) {
    const reachable = await probeMediaUrlReachability(api, url);
    if (reachable) reachableUrls.push(url);
    try {
      const fetched = await fetchRemoteMedia({ url, maxBytes: DEFAULT_MEDIA_MAX_BYTES });
      const saved = await saveMediaBuffer(
        fetched.buffer,
        fetched.contentType ?? undefined,
        "inbound",
        DEFAULT_MEDIA_MAX_BYTES
      );
      mediaPaths.push(saved.path);
      const mediaType = saved.contentType ?? fetched.contentType;
      if (mediaType) mediaTypes.push(mediaType);
    } catch (err) {
      api?.logger?.warn?.(`[${CHANNEL_ID}] media preload failed host=${safeUrlHost(url)} err=${String(err)}`);
    }
  }

  return { mediaUrls, reachableUrls, mediaPaths, mediaTypes };
}

function buildAttachmentSummary(payload) {
  const attachments = Array.isArray(payload?.attachments) ? payload.attachments : [];
  const mediaUrls = collectMediaUrls(payload);
  if (attachments.length === 0 && mediaUrls.length === 0) return "";

  const lines = [];
  const seenUrls = new Set();

  attachments.forEach((item, index) => {
    const fileName = String(item?.fileName || item?.filename || item?.name || `attachment-${index + 1}`).trim();
    const mime = String(item?.mime || item?.contentType || "").trim();
    const url = String(item?.getUrl || item?.url || item?.mediaUrl || "").trim();
    if (url) seenUrls.add(url);

    const tags = [];
    if (mime) tags.push(mime);
    if (url) tags.push(url);
    lines.push(`- ${fileName}${tags.length ? ` (${tags.join(" | ")})` : ""}`);
  });

  mediaUrls.forEach((url) => {
    if (!seenUrls.has(url)) lines.push(`- media (${url})`);
  });

  return lines.length > 0 ? `Attachments:\n${lines.join("\n")}` : "";
}

async function dispatchInboundReply(api, account, runtime, incoming) {
  const cfg = getConfigFromApi(api);
  const rt = api?.runtime;
  const dispatcher = rt?.channel?.reply?.dispatchReplyWithBufferedBlockDispatcher;
  const routeResolver = rt?.channel?.routing?.resolveAgentRoute;
  if (!cfg || typeof dispatcher !== "function" || typeof routeResolver !== "function") {
    return false;
  }

  const payload = incoming?.payload || {};
  const text = String(payload?.text || "").trim();
  const media = await resolveInboundMedia(api, payload);
  const mediaUrls = media.mediaUrls;
  const preferredMedia = media.mediaPaths.length > 0 ? media.mediaPaths : media.reachableUrls;
  const attachmentSummary = buildAttachmentSummary(payload);
  const rawBody = [text, attachmentSummary].filter(Boolean).join("\n\n").trim();
  if (!rawBody) return false;

  const peerId = String(payload?.senderId || payload?.from || incoming?.sessionId || incoming?.msgId || "app");

  const route = routeResolver({
    cfg,
    channel: PLUGIN_ID,
    accountId: account.id,
    peer: { kind: "dm", id: peerId },
  });

  const sendPayload = (replyPayload, kind) => {
    const outText = String(replyPayload?.text || "");
    if (!outText) return;

    if (kind === "block") {
      sendEvent(account, runtime, {
        name: "message.delta",
        msgId: incoming?.msgId || randomUUID(),
        payload: {
          delta: outText,
          final: false,
          sequence: runtime.nextSeq(),
        },
      });
      return;
    }

    sendEvent(account, runtime, {
      name: "message.recv",
      msgId: incoming?.msgId || randomUUID(),
      payload: {
        contentType: "text/plain",
        text: outText,
        replyTo: incoming?.msgId || null,
      },
    });
  };

  const baseCtx = {
    Body: rawBody,
    BodyForAgent: rawBody,
    RawBody: rawBody,
    CommandBody: rawBody,
    BodyForCommands: rawBody,
    ...(preferredMedia.length > 0
      ? {
          MediaUrl: preferredMedia[0],
          MediaUrls: preferredMedia,
          ...(media.mediaPaths.length > 0 ? { MediaPath: media.mediaPaths[0], MediaPaths: media.mediaPaths } : {}),
          ...(media.mediaTypes.length > 0 ? { MediaType: media.mediaTypes[0], MediaTypes: media.mediaTypes } : {}),
        }
      : {}),
    From: peerId,
    To: account.id,
    SessionKey: route.sessionKey,
    AccountId: account.id,
    ChatType: "direct",
    OriginatingChannel: PLUGIN_ID,
    OriginatingTo: peerId,
    MessageSid: incoming?.msgId || randomUUID(),
    ReplyToId: incoming?.msgId || undefined,
    CommandAuthorized: true,
  };

  const finalizeInboundContext = rt?.channel?.reply?.finalizeInboundContext;
  const ctxPayload = typeof finalizeInboundContext === "function"
    ? finalizeInboundContext(baseCtx)
    : baseCtx;

  await dispatcher({
    cfg,
    ctx: ctxPayload,
    dispatcherOptions: {
      deliver: async (replyPayload, info) => {
        sendPayload(replyPayload, info?.kind);
      },
      onError: (err, info) => {
        api?.logger?.error?.(`[${CHANNEL_ID}] reply dispatch error kind=${String(info?.kind || "unknown")} ${String(err)}`);
      },
      onSkip: (_payload, info) => {
        api?.logger?.warn?.(`[${CHANNEL_ID}] reply skipped kind=${String(info?.kind || "unknown")} reason=${String(info?.reason || "unknown")}`);
      },
    },
  });

  if (mediaUrls.length > 0 && preferredMedia.length === 0) {
    api?.logger?.warn?.(`[${CHANNEL_ID}] media unavailable after preload msgId=${String(incoming?.msgId || "")}`);
  }

  return true;
}

async function resolveWsTarget(account, log) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), DEFAULT_JOIN_TIMEOUT_MS);
  try {
    const endpoint = normalizeJoinResolveUrl(account.joinUrl);
    const response = await fetch(endpoint.toString(), {
      method: "POST",
      headers: { "content-type": "application/json" },
      signal: controller.signal,
      body: JSON.stringify({
        token: account.joinToken,
        clientType: "channel",
        channelId: account.channelId,
        accountId: account.id,
      }),
    });

    if (!response.ok) {
      const bodyText = await response.text().catch(() => "");
      throw new Error(`join resolve failed status=${response.status} body=${bodyText.slice(0, 200)}`);
    }

    const data = await response.json();
    const wsUrl = toWsUrl(String(data?.wsUrl || ""));
    const sessionToken = safeTrim(data?.sessionToken);
    if (!wsUrl || !sessionToken) {
      throw new Error("join resolve missing wsUrl/sessionToken");
    }

    return {
      wsUrl,
      headers: {
        Authorization: `Bearer ${sessionToken}`,
      },
    };
  } finally {
    clearTimeout(timer);
  }
}

function emitConnectionState(account, runtime, stateName, extra = {}) {
  sendEvent(account, runtime, {
    name: "connection.state",
    payload: {
      state: stateName,
      ...(extra.attempt != null ? { attempt: extra.attempt } : {}),
      ...(extra.reason ? { reason: extra.reason } : {}),
      ...(extra.nextRetryMs != null ? { nextRetryMs: extra.nextRetryMs } : {}),
    },
  });
}

async function runConnectProbe(account, log) {
  try {
    const probeBase = account.joinUrl;
    if (!probeBase) return true;
    const cloud = new URL(probeBase);
    const health = new URL(cloud.pathname.replace(/\/ws\/device$/, "/healthz") || "/healthz", cloud);
    health.protocol = cloud.protocol === "wss:" ? "https:" : cloud.protocol;

    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), account.connectProbeTimeoutMs);
    try {
      const response = await fetch(health.toString(), { signal: controller.signal });
      log?.info?.(`[${CHANNEL_ID}] [${account.id}] probe ${health.origin} => ${response.status}`);
      return response.ok;
    } finally {
      clearTimeout(timer);
    }
  } catch (err) {
    log?.warn?.(`[${CHANNEL_ID}] [${account.id}] probe failed ${String(err)}`);
    return false;
  }
}

function createRuntime(api, account) {
  const log = api?.logger ?? console;
  const state = {
    running: false,
    ws: null,
    seq: 0,
    droppedCount: 0,
    sendQueue: [],
    reconnectTimer: null,
    heartbeatTimer: null,
    idleTimer: null,
    wsPingTimer: null,
    reconnectAttempt: 0,
    stopped: false,
    lastStartAt: null,
    lastStopAt: null,
    lastError: null,
    lastInboundAt: null,
    lastOutboundAt: null,
    lastConnectedAt: null,
  };

  const cleanupIntervals = () => {
    if (state.heartbeatTimer) clearInterval(state.heartbeatTimer);
    if (state.idleTimer) clearInterval(state.idleTimer);
    if (state.wsPingTimer) clearInterval(state.wsPingTimer);
    state.heartbeatTimer = null;
    state.idleTimer = null;
    state.wsPingTimer = null;
  };

  const pushQueue = (msg) => {
    state.sendQueue.push(msg);
    if (state.sendQueue.length > account.maxQueueSize) {
      state.sendQueue.shift();
      state.droppedCount += 1;
      if (state.droppedCount === 1 || state.droppedCount % 25 === 0) {
        log.warn?.(`[${CHANNEL_ID}] [${account.id}] queue drop count=${state.droppedCount}`);
      }
    }
  };

  const flushQueue = () => {
    if (!state.ws || state.ws.readyState !== getWebSocket().OPEN) return;
    while (state.sendQueue.length > 0) {
      const queued = state.sendQueue.shift();
      try {
        state.ws.send(queued);
        state.lastOutboundAt = Date.now();
      } catch (err) {
        state.lastError = String(err);
        pushQueue(queued);
        break;
      }
    }
  };

  const scheduleReconnect = (why) => {
    if (state.stopped || state.reconnectTimer) return;
    state.reconnectAttempt += 1;
    const delayMs = computeBackoff(account, state.reconnectAttempt);
    log.warn?.(`[${CHANNEL_ID}] [${account.id}] reconnect attempt=${state.reconnectAttempt} in ${delayMs}ms reason=${why.reason}`);

    emitConnectionState(account, runtime, "reconnecting", {
      attempt: state.reconnectAttempt,
      reason: why.reason,
      nextRetryMs: delayMs,
    });

    state.reconnectTimer = setTimeout(() => {
      state.reconnectTimer = null;
      openSocket();
    }, delayMs);
  };

  const onDisconnected = (meta) => {
    state.running = false;
    state.lastStopAt = Date.now();
    const info = classifyDisconnect(meta);
    state.lastError = `${info.reason}${meta?.reason ? `: ${meta.reason}` : ""}`;
    cleanupIntervals();
    if (!state.stopped && info.recoverable) {
      scheduleReconnect(info);
    } else if (!info.recoverable) {
      log.error?.(`[${CHANNEL_ID}] [${account.id}] unrecoverable disconnect ${state.lastError}`);
    }
  };

  const onIdleCheck = () => {
    if (!state.ws || state.ws.readyState !== getWebSocket().OPEN) return;
    const lastActivity = Math.max(state.lastInboundAt || 0, state.lastOutboundAt || 0, state.lastConnectedAt || 0);
    if (!lastActivity) return;
    if (Date.now() - lastActivity < account.idleTimeoutMs) return;
    try {
      state.ws.close(4000, "idle timeout");
    } catch {
      // ignore
    }
  };

  const openSocket = async () => {
    if (state.stopped) return;

    let target;
    try {
      target = await resolveWsTarget(account, log);
    } catch (err) {
      state.lastError = String(err);
      log.error?.(`[${CHANNEL_ID}] [${account.id}] resolve ws target failed ${String(err)}`);
      scheduleReconnect({ reason: "resolve_failed" });
      return;
    }

    const masked = target.wsUrl.replace(/sessionToken=[^&]+/g, "sessionToken=REDACTED").replace(/sig=[^&]+/g, "sig=REDACTED");
    log.info?.(`[${CHANNEL_ID}] [${account.id}] opening ws ${masked}`);

    const ws = new (getWebSocket())(target.wsUrl, {
      headers: target.headers,
    });
    state.ws = ws;

    let disconnected = false;
    const disconnectOnce = (meta) => {
      if (disconnected) return;
      disconnected = true;
      onDisconnected(meta);
    };

    ws.on("open", () => {
      state.running = true;
      state.lastStartAt = Date.now();
      state.lastConnectedAt = Date.now();
      state.lastInboundAt = Date.now();
      state.lastOutboundAt = Date.now();
      state.lastError = null;
      state.reconnectAttempt = 0;

      flushQueue();
      emitConnectionState(account, runtime, "connected");

      cleanupIntervals();
      state.heartbeatTimer = setInterval(() => {
        sendEvent(account, runtime, {
          name: "presence",
          payload: {
            status: "online",
            source: CHANNEL_ID,
          },
        });
      }, account.heartbeatMs);

      state.wsPingTimer = setInterval(() => {
        if (!state.ws || state.ws.readyState !== getWebSocket().OPEN) return;
        try {
          state.ws.ping();
          state.lastOutboundAt = Date.now();
        } catch (err) {
          state.lastError = String(err);
          try {
            state.ws.close(1011, "ping failed");
          } catch {
            // ignore
          }
        }
      }, account.wsPingMs);

      state.idleTimer = setInterval(onIdleCheck, Math.min(30000, account.idleTimeoutMs));
    });

    ws.on("pong", () => {
      state.lastInboundAt = Date.now();
    });

    ws.on("message", (data) => {
      state.lastInboundAt = Date.now();
      handleIncoming(api, account, runtime, data.toString());
    });

    ws.on("close", (code, reasonBuffer) => {
      const reason = Buffer.isBuffer(reasonBuffer) ? reasonBuffer.toString("utf8") : String(reasonBuffer || "");
      log.warn?.(`[${CHANNEL_ID}] [${account.id}] ws closed code=${code || 0} reason=${reason || "n/a"}`);
      disconnectOnce({ code, reason });
    });

    ws.on("error", (err) => {
      log.error?.(`[${CHANNEL_ID}] [${account.id}] ws error ${String(err)}`);
      disconnectOnce({ message: String(err) });
    });
  };

  const runtime = {
    account,
    state,
    start() {
      state.stopped = false;
      openSocket();
    },
    close() {
      state.stopped = true;
      if (state.reconnectTimer) {
        clearTimeout(state.reconnectTimer);
        state.reconnectTimer = null;
      }
      cleanupIntervals();
      if (state.ws) {
        try {
          state.ws.close(1000, "shutdown");
        } catch {
          // ignore
        }
      }
      state.running = false;
      state.lastStopAt = Date.now();
    },
    send(payload) {
      const msg = JSON.stringify(payload);
      if (state.ws && state.ws.readyState === getWebSocket().OPEN) {
        try {
          state.ws.send(msg);
          state.lastOutboundAt = Date.now();
          return;
        } catch (err) {
          state.lastError = String(err);
        }
      }
      pushQueue(msg);
    },
    nextSeq() {
      state.seq += 1;
      return state.seq;
    },
    snapshot() {
      return {
        running: state.running,
        queueSize: state.sendQueue.length,
        droppedCount: state.droppedCount,
        reconnectAttempt: state.reconnectAttempt,
        lastStartAt: state.lastStartAt,
        lastStopAt: state.lastStopAt,
        lastError: state.lastError,
        lastInboundAt: state.lastInboundAt,
        lastOutboundAt: state.lastOutboundAt,
      };
    },
  };

  return runtime;
}

function ensureRuntime(api, account) {
  const existing = runtimes.get(account.id);
  if (existing) {
    existing.account = account;
    return existing;
  }
  const runtime = createRuntime(api, account);
  runtimes.set(account.id, runtime);
  return runtime;
}

function withAccountRuntime(api, accountId) {
  const account = resolveAccount(getConfigFromApi(api), accountId);
  if (!account) throw new Error("unknown account");
  if (!isAccountConfigured(account)) throw new Error("account not configured");

  const runtime = ensureRuntime(api, account);
  if (!runtime.state.running && !runtime.state.stopped) {
    runtime.start();
  }

  return { account, runtime };
}

function startAccount(api, account) {
  const log = api?.logger ?? console;
  log.info?.(`[${CHANNEL_ID}] [${account.id}] startAccount enabled=${account.enabled} configured=${account.configured}`);

  if (!isAccountConfigured(account)) {
    log.warn?.(`[${CHANNEL_ID}] [${account.id}] skipped start: incomplete config`);
    return null;
  }

  const runtime = ensureRuntime(api, account);
  if (!runtime.state.running) {
    runtime.state.stopped = false;
    runtime.start();
  }

  void runConnectProbe(account, log);
  return runtime;
}

function handleIncoming(api, account, runtime, raw) {
  let message = null;
  try {
    message = JSON.parse(raw);
  } catch {
    return;
  }

  if (!message || message.type !== "event") return;

  if (message.name === "message.send") {
    const payload = message.payload || {};
    const mediaUrls = collectMediaUrls(payload);
    const attachments = Array.isArray(payload.attachments) ? payload.attachments : [];
    const hasAttachments = attachments.length > 0;
    const hasMediaUrls = mediaUrls.length > 0;
    const textLen = String(payload?.text || "").length;
    const sampleNames = attachments
      .slice(0, 3)
      .map((item) => String(item?.fileName || item?.filename || item?.name || "").trim())
      .filter(Boolean)
      .join("|") || "-";
    const sampleMimes = attachments
      .slice(0, 3)
      .map((item) => String(item?.mime || item?.contentType || "").trim())
      .filter(Boolean)
      .join("|") || "-";
    const sampleKeys = attachments
      .slice(0, 2)
      .map((item) => Object.keys(item || {}).sort().join(","))
      .filter(Boolean)
      .join(" / ") || "-";

    api?.logger?.info?.(
      `[${CHANNEL_ID}] [${account.id}] inbound message.send msgId=${String(message?.msgId || "")} textLen=${textLen} attachments=${attachments.length} mediaUrls=${mediaUrls.length} sampleNames=${sampleNames} sampleMimes=${sampleMimes} sampleKeys=${sampleKeys}`
    );
    if (hasAttachments && !hasMediaUrls) {
      api?.logger?.warn?.(
        `[${CHANNEL_ID}] [${account.id}] attachment payload detected but no media URL resolved msgId=${String(message?.msgId || "")}`
      );
    }

    sendEvent(account, runtime, {
      name: "message.recv",
      msgId: message.msgId || randomUUID(),
      payload: {
        contentType: "text/plain",
        text: (hasAttachments || hasMediaUrls)
          ? "已收到附件，正在分析中..."
          : "已收到，正在思考中...",
        replyTo: message.msgId || null,
        phase: "processing",
      },
    });

    Promise.resolve(dispatchInboundReply(api, account, runtime, message))
      .catch((err) => {
        api?.logger?.error?.(`[${CHANNEL_ID}] inbound dispatch failed ${String(err)}`);
      });

    sendEvent(account, runtime, {
      name: "ack",
      msgId: randomUUID(),
      payload: {
        ack: message.msgId,
        status: "processed",
        attempt: runtime.state.reconnectAttempt,
        receivedAt: Date.now(),
      },
    });

    return;
  }

  if (message.name === "ack") {
    api?.logger?.info?.(`[${CHANNEL_ID}] [${account.id}] ack received ${String(message?.payload?.ack || "")}`);
  }
}

function buildTopLevelSchema() {
  return {
    type: "object",
    additionalProperties: false,
    required: ["joinUrl", "joinToken"],
    properties: {
      enabled: { type: "boolean", default: true },
      joinUrl: { type: "string" },
      joinToken: { type: "string" },
      channelId: { type: "string", default: CHANNEL_ID },
      heartbeatMs: { type: "number", default: DEFAULT_HEARTBEAT_MS },
      reconnectInitialMs: { type: "number", default: DEFAULT_RECONNECT_INITIAL_MS },
      reconnectMaxMs: { type: "number", default: DEFAULT_RECONNECT_MAX_MS },
      reconnectFactor: { type: "number", default: DEFAULT_RECONNECT_FACTOR },
      reconnectJitter: { type: "number", default: DEFAULT_RECONNECT_JITTER },
      maxQueueSize: { type: "number", default: DEFAULT_MAX_QUEUE_SIZE },
      idleTimeoutMs: { type: "number", default: DEFAULT_IDLE_TIMEOUT_MS },
      connectProbeTimeoutMs: { type: "number", default: DEFAULT_CONNECT_PROBE_TIMEOUT_MS },
      wsPingMs: { type: "number", default: DEFAULT_WS_PING_MS },
    },
  };
}

function buildUiHints() {
  return {
    joinUrl: {
      label: "Join Resolve Url",
      placeholder: "https://chat.huishentechnology.com/v1/join/resolve",
    },
    joinToken: {
      label: "Join Token",
      sensitive: true,
    },
    channelId: { label: "Channel Id" },
    heartbeatMs: { label: "Heartbeat Ms", advanced: true },
    reconnectInitialMs: { label: "Reconnect Initial Ms", advanced: true },
    reconnectMaxMs: { label: "Reconnect Max Ms", advanced: true },
    reconnectFactor: { label: "Reconnect Factor", advanced: true },
    reconnectJitter: { label: "Reconnect Jitter", advanced: true },
    maxQueueSize: { label: "Max Queue Size", advanced: true },
    idleTimeoutMs: { label: "Idle Timeout Ms", advanced: true },
    connectProbeTimeoutMs: { label: "Connect Probe Timeout Ms", advanced: true },
    wsPingMs: { label: "WS Ping Ms", advanced: true },
  };
}

function register(api) {
  api.registerChannel({
    plugin: {
      id: PLUGIN_ID,
      meta: {
        order: 900,
        label: "NexusChat-channel",
        detailLabel: "nexuschat",
      },
      reload: {
        configPrefixes: [`channels.${PLUGIN_ID}`, `channels.${CHANNEL_ID}`],
      },
      configSchema: {
        schema: buildTopLevelSchema(),
        uiHints: buildUiHints(),
      },
      capabilities: {
        chatTypes: ["direct"],
        media: ["image"],
        blockStreaming: true,
      },
      config: {
        listAccountIds,
        resolveAccount,
        isConfigured: isAccountConfigured,
      },
      status: {
        defaultRuntime: {
          accountId: "default",
          running: false,
          connected: false,
        },
        buildAccountSnapshot: async ({ account, cfg, runtime }) => {
          const resolved = resolveAccount(cfg, account?.id || "default") || account;
          return {
            accountId: resolved?.id || "default",
            enabled: Boolean(resolved?.enabled !== false),
            configured: isAccountConfigured(resolved),
            running: Boolean(runtime?.running),
            connected: Boolean(runtime?.connected ?? runtime?.running),
            lastStartAt: runtime?.lastStartAt ?? null,
            lastStopAt: runtime?.lastStopAt ?? null,
            lastError: runtime?.lastError ?? null,
            queueSize: runtime?.queueSize ?? 0,
            reconnectAttempt: runtime?.reconnectAttempt ?? 0,
            droppedCount: runtime?.droppedCount ?? 0,
          };
        },
        buildChannelSummary: async ({ snapshot }) => ({
          configured: Boolean(snapshot?.configured),
          running: Boolean(snapshot?.running),
          connected: Boolean(snapshot?.connected),
          lastStartAt: snapshot?.lastStartAt ?? null,
          lastStopAt: snapshot?.lastStopAt ?? null,
          lastError: snapshot?.lastError ?? null,
        }),
      },
      gateway: {
        startAccount: async ({ cfg, accountId, abortSignal, setStatus, log }) => {
          latestConfig = cfg;
          const account = resolveAccount(cfg, accountId);

          if (!account || !account.enabled) {
            setStatus({
              accountId,
              running: false,
              connected: false,
              lastError: "disabled",
            });
            return;
          }

          if (!isAccountConfigured(account)) {
            setStatus({
              accountId,
              running: false,
              connected: false,
              lastError: "not configured",
            });
            return;
          }

          const runtime = startAccount(api, account);
          const pushStatus = () => {
            setStatus({
              accountId,
              running: Boolean(runtime?.state?.running),
              connected: Boolean(runtime?.state?.running),
              ...runtime?.snapshot?.(),
            });
          };

          pushStatus();
          const ticker = setInterval(pushStatus, 1000);

          await new Promise((resolve) => {
            if (abortSignal?.aborted) {
              resolve();
              return;
            }
            abortSignal?.addEventListener("abort", resolve, { once: true });
          });

          clearInterval(ticker);

          const current = runtimes.get(accountId);
          if (current) {
            current.close();
          }

          setStatus({
            accountId,
            running: false,
            connected: false,
            ...current?.snapshot?.(),
          });

          log?.info?.(`[${CHANNEL_ID}] [${accountId}] stop requested`);
        },
        stopAccount: async ({ accountId, setStatus }) => {
          const runtime = runtimes.get(accountId);
          if (runtime) {
            runtime.close();
            runtimes.delete(accountId);
          }
          setStatus({
            accountId,
            running: false,
            connected: false,
            ...runtime?.snapshot?.(),
          });
        },
      },
      outbound: {
        deliveryMode: "direct",
        sendText: async ({ text, accountId, msgId, replyTo }) => {
          const { account, runtime } = withAccountRuntime(api, accountId);
          sendEvent(account, runtime, {
            name: "message.recv",
            msgId,
            payload: {
              contentType: "text/plain",
              text,
              replyTo: replyTo || null,
            },
          });
        },
        sendMedia: async ({ attachments, accountId, msgId, text }) => {
          const { account, runtime } = withAccountRuntime(api, accountId);
          sendEvent(account, runtime, {
            name: "message.recv",
            msgId,
            payload: {
              contentType: "image",
              text: text || "",
              attachments: attachments || [],
            },
          });
        },
      },
      streaming: {
        deliveryMode: "direct",
        sendDelta: async ({ delta, accountId, msgId, sequence, final }) => {
          const { account, runtime } = withAccountRuntime(api, accountId);
          sendEvent(account, runtime, {
            name: "message.delta",
            msgId,
            payload: {
              delta,
              final: Boolean(final),
              sequence: sequence ?? runtime.nextSeq(),
            },
          });
        },
      },
    },
  });
}

const plugin = {
  id: PLUGIN_ID,
  name: "NexusChat-channel",
  description: "Outbound OpenClaw channel for NexusChat cloud with URL+token join only",
  configSchema: {
    ...buildTopLevelSchema(),
  },
  meta: {
    order: 900,
  },
  register,
};

module.exports = plugin;
module.exports.register = register;
module.exports.activate = register;
