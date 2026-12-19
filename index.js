"use strict";

const http = require("node:http");
const https = require("node:https");
const fs = require("node:fs");
const path = require("node:path");
const os = require("node:os");
const crypto = require("node:crypto");
const { WebSocketServer } = require("ws");

const CALL = 2;
const CALLRESULT = 3;
const CALLERROR = 4;

const MAX_PAYLOAD = 64 * 1024;
const MAX_CLIENTS = 50;
const MAX_KNOWN_CPS = 100;
const MAX_PENDING_PER_CP = 16;
const MAX_CP_ID_LEN = 48;
const MAX_IDTAG_LEN = 20;
const MAX_NAME_LEN = 64;
const MAX_SEEN_CALLS = 200;
const CALL_TIMEOUT_MS = 15000;
const HEARTBEAT_TOLERANCE_MS = 30000;

const CHARGING_STATUSES = new Set(["Charging", "Preparing", "SuspendedEV", "SuspendedEVSE"]);

let savedApi = null;
let log = null;
let server = null;
let wss = null;
let disposeCommand = null;
let disposeAction = null;
let heartbeatTimer = null;
let stopping = false;
let msgCounter = 0;

const chargePoints = new Map();

function safeLog(level, msg) {
  if (stopping || typeof log !== "function") return;
  try { log(level, msg); } catch (_) {}
}

function truncate(str, max = 80) {
  const s = String(str == null ? "" : str);
  return s.length > max ? s.slice(0, max) + "…" : s;
}

function nextMsgId() {
  msgCounter += 1;
  return String(msgCounter);
}

function normalizePrefix(prefix) {
  if (!prefix || prefix === "/") return "";
  const p = String(prefix).startsWith("/") ? String(prefix) : `/${prefix}`;
  return p.replace(/\/+$/, "") || "";
}

function isValidCpId(id) {
  return typeof id === "string" && id.length > 0 && id.length <= MAX_CP_ID_LEN && /^[A-Za-z0-9._:-]+$/.test(id);
}

function extractChargePointId(reqUrl, prefix) {
  try {
    const pathname = new URL(reqUrl || "/", "http://localhost").pathname;
    const base = normalizePrefix(prefix);
    let rest = pathname;
    if (base) {
      if (pathname !== base && !pathname.startsWith(base + "/")) return null;
      rest = pathname.slice(base.length);
    }
    const id = decodeURIComponent(rest.replace(/^\/+/, "").replace(/\/+$/, ""));
    return isValidCpId(id) ? id : null;
  } catch {
    return null;
  }
}

function shortHash(str) {
  return crypto.createHash("sha1").update(String(str)).digest("hex").slice(0, 6);
}

function deviceIdInUse(deviceId, excludeCpId) {
  for (const [id, cp] of chargePoints.entries()) {
    if (id !== excludeCpId && cp.deviceId === deviceId) return true;
  }
  return false;
}

function computeDeviceId(cpId) {
  const base = `ocpp-${String(cpId).replace(/[^a-zA-Z0-9_-]/g, "_")}`;
  if (!deviceIdInUse(base, cpId)) return base;
  return `${base}-${shortHash(cpId)}`;
}

function stableDeviceId(cpId, persisted) {
  if (typeof persisted === "string" && persisted && !deviceIdInUse(persisted, cpId)) return persisted;
  return computeDeviceId(cpId);
}

function isObj(v) {
  return v && typeof v === "object" && !Array.isArray(v);
}

function sendRaw(ws, frame) {
  if (!ws || ws.readyState !== ws.OPEN) return false;
  try {
    ws.send(JSON.stringify(frame));
    return true;
  } catch (_) {
    return false;
  }
}

function rememberCall(cp, id, frame) {
  if (!cp || typeof id !== "string" || !id) return;
  if (cp.seenCalls.has(id)) cp.seenCalls.delete(id);
  cp.seenCalls.set(id, frame);
  while (cp.seenCalls.size > MAX_SEEN_CALLS) {
    const first = cp.seenCalls.keys().next().value;
    cp.seenCalls.delete(first);
  }
}

function sendResult(cp, id, payload) {
  if (typeof id !== "string" || !id || id.length > 64) return;
  const frame = [CALLRESULT, id, isObj(payload) ? payload : {}];
  rememberCall(cp, id, frame);
  sendRaw(cp.ws, frame);
}

function sendError(cp, id, code, description, details) {
  if (typeof id !== "string" || !id) id = "-";
  const safeId = String(id).slice(0, 64);
  const frame = [CALLERROR, safeId, String(code || "InternalError"), String(description || ""), isObj(details) ? details : {}];
  rememberCall(cp, safeId, frame);
  sendRaw(cp.ws, frame);
}

function normalizeIdTag(tag) {
  const t = String(tag == null ? "" : tag).trim();
  if (!t) return "doimus";
  return t.slice(0, MAX_IDTAG_LEN);
}

function toFiniteNumber(v) {
  const n = Number(v);
  return Number.isFinite(n) ? n : null;
}

function normalizeEnergyValue(value, unit) {
  const n = toFiniteNumber(value);
  if (n == null || n < 0) return null;
  const u = String(unit || "").toLowerCase();
  if (u === "wh") return n / 1000;
  if (u === "kwh") return n;
  if (!u && n >= 100000) return n / 1000;
  return n;
}

function normalizeSampleValue(meas, value, unit) {
  const n = toFiniteNumber(value);
  if (n == null) return null;
  if (meas === "Energy.Active.Import.Register") {
    return n < 0 ? null : normalizeEnergyValue(n, unit);
  }
  if (meas === "Power.Active.Import" && (n < 0 || n > 1000000)) return null;
  if (meas === "Current.Import" && (n < 0 || n > 10000)) return null;
  if (meas === "Voltage" && (n < 0 || n > 10000)) return null;
  return n;
}

function normalizeAllowedList(val) {
  if (!Array.isArray(val)) return [];
  return val.map((v) => String(v).trim()).filter(Boolean).slice(0, 200);
}

function isAllowedCp(config, cpId) {
  const allowed = normalizeAllowedList(config && config.allowedChargePoints);
  if (allowed.length === 0) return true;
  return allowed.includes(cpId);
}

function isAllowedIdTag(config, idTag) {
  const policy = String((config && config.authorizePolicy) || "accept");
  if (policy === "reject") return false;
  if (policy === "allowlist") {
    const allowed = normalizeAllowedList(config && config.allowedIdTags);
    if (allowed.length === 0) return false;
    return allowed.includes(String(idTag || ""));
  }
  return true;
}

function configuredHeartbeatInterval(config) {
  const n = toFiniteNumber(config && config.heartbeatIntervalSec);
  if (n == null) return 60;
  return Math.max(10, Math.min(3600, Math.trunc(n)));
}

function validateAndNormalizeConfig(raw) {
  const c = isObj(raw) ? raw : {};
  const out = {};

  const port = c.port == null ? 9000 : Number(c.port);
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    throw new Error("port must be an integer between 1 and 65535");
  }
  out.port = port;

  const bindAddress = c.bindAddress == null ? "0.0.0.0" : String(c.bindAddress).trim();
  if (!bindAddress || /[\s]/.test(bindAddress) || bindAddress.length > 255) {
    throw new Error("bindAddress must be a non-empty hostname/IP without whitespace");
  }
  out.bindAddress = bindAddress;

  const pathPrefixRaw = c.pathPrefix == null ? "/" : String(c.pathPrefix);
  const pathPrefix = normalizePrefix(pathPrefixRaw) || "/";
  if (pathPrefix !== "/" && !/^\/[A-Za-z0-9._~-]+(\/[A-Za-z0-9._~-]+)*$/.test(pathPrefix)) {
    throw new Error("pathPrefix must be '/' or a valid path like '/ocpp'");
  }
  out.pathPrefix = pathPrefix;

  const idTag = c.idTag == null ? "doimus" : String(c.idTag).trim();
  if (!idTag || idTag.length > MAX_IDTAG_LEN || !/^[\x21-\x7E]+$/.test(idTag)) {
    throw new Error("idTag must be 1-20 printable ASCII characters");
  }
  out.idTag = idTag;

  const hb = c.heartbeatIntervalSec == null ? 60 : Number(c.heartbeatIntervalSec);
  if (!Number.isInteger(hb) || hb < 10 || hb > 3600) {
    throw new Error("heartbeatIntervalSec must be an integer between 10 and 3600");
  }
  out.heartbeatIntervalSec = hb;

  const policy = c.authorizePolicy == null ? "accept" : String(c.authorizePolicy);
  if (!["accept", "reject", "allowlist"].includes(policy)) {
    throw new Error("authorizePolicy must be accept, reject, or allowlist");
  }
  out.authorizePolicy = policy;

  out.allowedChargePoints = normalizeAllowedList(c.allowedChargePoints);
  out.allowedIdTags = normalizeAllowedList(c.allowedIdTags);

  // Optional HTTP Basic auth on WebSocket upgrade
  const basicAuthUser = c.basicAuthUser == null ? "" : String(c.basicAuthUser);
  const basicAuthPassword = c.basicAuthPassword == null ? "" : String(c.basicAuthPassword);
  if ((basicAuthUser && !basicAuthPassword) || (!basicAuthUser && basicAuthPassword)) {
    throw new Error("basicAuthUser and basicAuthPassword must be set together");
  }
  out.basicAuthUser = basicAuthUser;
  out.basicAuthPassword = basicAuthPassword;

  // Optional TLS (wss)
  const tlsKeyPath = c.tlsKeyPath == null ? "" : String(c.tlsKeyPath).trim();
  const tlsCertPath = c.tlsCertPath == null ? "" : String(c.tlsCertPath).trim();
  const tlsCaPath = c.tlsCaPath == null ? "" : String(c.tlsCaPath).trim();
  if ((tlsKeyPath && !tlsCertPath) || (!tlsKeyPath && tlsCertPath)) {
    throw new Error("tlsKeyPath and tlsCertPath must be set together");
  }
  out.tlsKeyPath = tlsKeyPath;
  out.tlsCertPath = tlsCertPath;
  out.tlsCaPath = tlsCaPath;

  return out;
}

function isTxActive(cp) {
  return !!(cp && cp.transactionId != null && CHARGING_STATUSES.has(cp.connectorStatus));
}

function safeEqual(a, b) {
  const ba = Buffer.from(String(a));
  const bb = Buffer.from(String(b));
  if (ba.length !== bb.length) return false;
  return crypto.timingSafeEqual(ba, bb);
}

function checkBasicAuth(req, config) {
  const user = config && config.basicAuthUser;
  const pass = config && config.basicAuthPassword;
  if (!user) return true; // no auth configured
  const header = String(req.headers.authorization || "");
  if (!header.startsWith("Basic ")) return false;
  let decoded = "";
  try {
    decoded = Buffer.from(header.slice(6), "base64").toString("utf8");
  } catch (_) {
    return false;
  }
  const idx = decoded.indexOf(":");
  if (idx < 0) return false;
  const u = decoded.slice(0, idx);
  const p = decoded.slice(idx + 1);
  return safeEqual(u, user) && safeEqual(p, pass);
}

function rejectUpgrade(socket, status, headers) {
  let msg = `HTTP/1.1 ${status}\r\n`;
  if (headers && isObj(headers)) {
    for (const [k, v] of Object.entries(headers)) msg += `${k}: ${v}\r\n`;
  }
  msg += "\r\n";
  try { socket.write(msg); } catch (_) {}
  try { socket.destroy(); } catch (_) {}
}

function dataDir() {
  return process.env.DOIMUS_DATA || path.join(os.homedir(), ".doimus");
}

function stateFile() {
  return path.join(dataDir(), "doimus-ocpp-state.json");
}

function loadPersistedState() {
  try {
    const raw = fs.readFileSync(stateFile(), "utf8");
    const parsed = JSON.parse(raw);
    if (!parsed || !isObj(parsed.chargePoints)) return;
    const entries = Object.entries(parsed.chargePoints);
    for (const [cpId, data] of entries) {
      if (!isValidCpId(cpId) || !isObj(data)) continue;
      chargePoints.set(cpId, {
        ws: null,
        deviceId: null,
        name: typeof data.name === "string" ? data.name.slice(0, MAX_NAME_LEN) : null,
        online: false,
        connectorStatus: "Unavailable",
        connectorId: Number.isInteger(data.connectorId) ? data.connectorId : 1,
        transactionId: null,
        tx: {
          idTag: null,
          startTime: null,
          stopTime: null,
        },
        meter: {
          power: 0,
          energy: toFiniteNumber(data?.meter?.energy) || 0,
          current: 0,
          voltage: 0,
        },
        pending: new Map(),
        seenCalls: new Map(),
        heartbeatIntervalSec: toFiniteNumber(data.heartbeatIntervalSec) || 60,
        lastSeen: 0,
      });
    }
    for (const [cpId, cp] of chargePoints.entries()) {
      const data = parsed.chargePoints[cpId];
      cp.deviceId = stableDeviceId(cpId, data && data.deviceId);
      // restore persisted tx meta only as historical (not active, since offline)
      if (data && isObj(data.tx)) {
        cp.tx.idTag = typeof data.tx.idTag === "string" ? data.tx.idTag.slice(0, MAX_IDTAG_LEN) : null;
        cp.tx.startTime = typeof data.tx.startTime === "string" ? data.tx.startTime : null;
        cp.tx.stopTime = typeof data.tx.stopTime === "string" ? data.tx.stopTime : null;
      }
    }
  } catch (_) {
    // best effort
  }
}

let saveTimer = null;
function scheduleSave() {
  if (saveTimer) return;
  saveTimer = setTimeout(() => {
    saveTimer = null;
    flushSave();
  }, 1000);
  saveTimer.unref();
}

function flushSave() {
  if (saveTimer) { clearTimeout(saveTimer); saveTimer = null; }
  try {
    const out = { chargePoints: {} };
    for (const [cpId, cp] of chargePoints.entries()) {
      out.chargePoints[cpId] = {
        deviceId: cp.deviceId,
        name: cp.name || null,
        connectorStatus: cp.connectorStatus || "Unknown",
        connectorId: cp.connectorId || 1,
        transactionId: cp.online ? (cp.transactionId == null ? null : cp.transactionId) : null,
        tx: {
          idTag: cp.tx.idTag || null,
          startTime: cp.tx.startTime || null,
          stopTime: cp.tx.stopTime || null,
        },
        meter: {
          power: cp.meter.power || 0,
          energy: cp.meter.energy || 0,
          current: cp.meter.current || 0,
          voltage: cp.meter.voltage || 0,
        },
        heartbeatIntervalSec: cp.heartbeatIntervalSec || 60,
      };
    }
    fs.mkdirSync(dataDir(), { recursive: true });
    const tmp = `${stateFile()}.tmp`;
    fs.writeFileSync(tmp, JSON.stringify(out), { mode: 0o600 });
    fs.renameSync(tmp, stateFile());
  } catch (_) {
    // best effort
  }
}

function getCpByDeviceId(deviceId) {
  for (const [cpId, cp] of chargePoints.entries()) {
    if (cp.deviceId === deviceId) return [cpId, cp];
  }
  return null;
}

function ensureCp(cpId, ws) {
  let cp = chargePoints.get(cpId);
  if (!cp) {
    cp = {
      ws: null,
      deviceId: computeDeviceId(cpId),
      name: null,
      online: false,
      connectorStatus: "Unknown",
      connectorId: 1,
      transactionId: null,
      tx: { idTag: null, startTime: null, stopTime: null },
      meter: { power: 0, energy: 0, current: 0, voltage: 0 },
      pending: new Map(),
      seenCalls: new Map(),
      heartbeatIntervalSec: 60,
      lastSeen: Date.now(),
    };
    chargePoints.set(cpId, cp);
  }
  if (ws) cp.ws = ws;
  return cp;
}

function sendCall(cp, action, payload) {
  return new Promise((resolve, reject) => {
    if (!cp || !cp.ws || cp.ws.readyState !== cp.ws.OPEN) {
      reject(new Error("Charge point is not connected"));
      return;
    }
    if (cp.pending.size >= MAX_PENDING_PER_CP) {
      reject(new Error("Too many pending OCPP calls"));
      return;
    }
    const id = nextMsgId();
    const timeout = setTimeout(() => {
      cp.pending.delete(id);
      reject(new Error(`Timeout waiting for ${action} response`));
    }, CALL_TIMEOUT_MS);
    if (typeof timeout.unref === "function") timeout.unref();
    cp.pending.set(id, { resolve, reject, timeout, action });
    if (!sendRaw(cp.ws, [CALL, id, action, isObj(payload) ? payload : {}])) {
      clearTimeout(timeout);
      cp.pending.delete(id);
      reject(new Error("Failed to send OCPP call"));
    }
  });
}

const CHARGER_UI_ROWS = [
  {type:"toggle",key:"on",label:"Charging"},
  {type:"value",key:"connector_status",label:"Connector status"},
  {type:"value",key:"power",label:"Power",unit:"W"},
  {type:"value",key:"energy",label:"Energy",unit:"kWh"},
  {type:"value",key:"current",label:"Current",unit:"A"},
  {type:"value",key:"voltage",label:"Voltage",unit:"V"},
];

function deviceStateFor(cp) {
  const active = isTxActive(cp);
  return {
    on: active,
    online: !!cp.online,
    outlet_in_use: active,
    power: cp.meter.power || 0,
    energy: cp.meter.energy || 0,
    current: cp.meter.current || 0,
    voltage: cp.meter.voltage || 0,
    connector_status: cp.connectorStatus || "Unknown",
  };
}

function registerOrUpdateDevice(api, cpId) {
  if (!api || stopping) return;
  const cp = chargePoints.get(cpId);
  if (!cp) return;
  try {
    api.registerDevice({
      id: cp.deviceId,
      name: cp.name || `EV Charger ${cpId}`,
      type: "car_charger",
      capabilities: ["on", "online", "power", "energy", "current", "voltage", "outlet_in_use"],
      state: deviceStateFor(cp),
      metadata: {
        icon: "car_charger",
        ui: {
          sections: [
            {
              title: "EV Charger",
              rows: CHARGER_UI_ROWS,
            },
          ],
        },
      },
    });
  } catch (_) {}
}

function pushState(api, cpId) {
  if (!api || stopping) return;
  const cp = chargePoints.get(cpId);
  if (!cp) return;
  try {
    api.updateDeviceState(cp.deviceId, deviceStateFor(cp));
  } catch (_) {}
}

function handleMeterValues(cp, payload) {
  if (!isObj(payload)) return;
  const values = Array.isArray(payload.meterValue) ? payload.meterValue.slice(0, 50) : [];
  for (const mv of values) {
    if (!isObj(mv)) continue;
    const samples = Array.isArray(mv.sampledValue) ? mv.sampledValue.slice(0, 32) : [];
    for (const s of samples) {
      if (!isObj(s)) continue;
      const meas = String(s.measurand || "Energy.Active.Import.Register");
      const val = normalizeSampleValue(meas, s.value, s.unit);
      if (val == null) continue;
      if (meas === "Power.Active.Import") cp.meter.power = val;
      else if (meas === "Energy.Active.Import.Register") {
        if (val >= (cp.meter.energy || 0)) cp.meter.energy = val;
      } else if (meas === "Current.Import") cp.meter.current = val;
      else if (meas === "Voltage") cp.meter.voltage = val;
    }
  }
}

function onCall(cpId, msgId, action, payload, config) {
  const api = savedApi;
  const cp = chargePoints.get(cpId);
  if (!cp) return;
  cp.lastSeen = Date.now();

  switch (action) {
    case "BootNotification": {
      const vendor = typeof payload.chargePointVendor === "string" ? payload.chargePointVendor.slice(0, MAX_NAME_LEN) : "";
      const model = typeof payload.chargePointModel === "string" ? payload.chargePointModel.slice(0, MAX_NAME_LEN) : "";
      const name = [vendor, model].filter(Boolean).join(" ").trim();
      if (name) cp.name = name.slice(0, MAX_NAME_LEN);
      const interval = configuredHeartbeatInterval(config);
      cp.heartbeatIntervalSec = interval;
      registerOrUpdateDevice(api, cpId);
      sendResult(cp, msgId, {
        status: "Accepted",
        currentTime: new Date().toISOString(),
        interval,
      });
      scheduleSave();
      safeLog("info", `Charge point ${truncate(cpId)} booted (${truncate(cp.name || "unknown", 40)})`);
      break;
    }
    case "Heartbeat":
      sendResult(cp, msgId, { currentTime: new Date().toISOString() });
      break;
    case "StatusNotification": {
      const status = typeof payload.status === "string" ? payload.status : null;
      const connectorId = toFiniteNumber(payload.connectorId);
      if (connectorId != null && connectorId > 0) cp.connectorId = Math.trunc(connectorId);
      if (status) cp.connectorStatus = status;
      if (status === "Faulted" || status === "Available" || status === "Finishing") {
        cp.transactionId = null;
        if (status === "Available" || status === "Finishing") {
          cp.tx.stopTime = cp.tx.stopTime || new Date().toISOString();
        }
      }
      sendResult(cp, msgId, {});
      pushState(api, cpId);
      scheduleSave();
      safeLog("info", `Charge point ${truncate(cpId)} status: ${truncate(cp.connectorStatus)}`);
      break;
    }
    case "Authorize": {
      const idTag = String(payload.idTag || "");
      const accepted = isAllowedIdTag(config, idTag);
      sendResult(cp, msgId, { idTagInfo: { status: accepted ? "Accepted" : "Invalid" } });
      break;
    }
    case "StartTransaction": {
      const connectorId = toFiniteNumber(payload.connectorId);
      if (connectorId != null && connectorId > 0) cp.connectorId = Math.trunc(connectorId);
      const txId = payload.transactionId != null ? payload.transactionId : (cp.transactionId || Math.floor(Date.now() / 1000));
      const startTag = typeof payload.idTag === "string" ? payload.idTag.slice(0, MAX_IDTAG_LEN) : null;
      const startTime = typeof payload.timestamp === "string" ? payload.timestamp : new Date().toISOString();
      cp.transactionId = txId;
      cp.tx.idTag = startTag;
      cp.tx.startTime = startTime;
      cp.tx.stopTime = null;
      if (!CHARGING_STATUSES.has(cp.connectorStatus)) cp.connectorStatus = "Charging";
      const meterStart = normalizeEnergyValue(payload.meterStart, "wh");
      if (meterStart != null && (cp.meter.energy == null || cp.meter.energy === 0 || meterStart >= cp.meter.energy)) {
        cp.meter.energy = meterStart;
      }
      sendResult(cp, msgId, { idTagInfo: { status: "Accepted" }, transactionId: txId });
      pushState(api, cpId);
      scheduleSave();
      safeLog("info", `Charge point ${truncate(cpId)} started transaction ${truncate(txId)}`);
      break;
    }
    case "StopTransaction": {
      const txId = payload.transactionId;
      if (cp.transactionId != null && txId != null && String(txId) !== String(cp.transactionId)) {
        sendResult(cp, msgId, { idTagInfo: { status: "Invalid" } });
        break;
      }
      const meterStop = normalizeEnergyValue(payload.meterStop, "wh");
      if (meterStop != null && meterStop >= (cp.meter.energy || 0)) cp.meter.energy = meterStop;
      cp.tx.idTag = typeof payload.idTag === "string" ? payload.idTag.slice(0, MAX_IDTAG_LEN) : cp.tx.idTag;
      cp.tx.stopTime = typeof payload.timestamp === "string" ? payload.timestamp : new Date().toISOString();
      cp.transactionId = null;
      if (!["Faulted", "Unavailable"].includes(cp.connectorStatus)) cp.connectorStatus = "Available";
      sendResult(cp, msgId, { idTagInfo: { status: "Accepted" } });
      pushState(api, cpId);
      scheduleSave();
      safeLog("info", `Charge point ${truncate(cpId)} stopped transaction`);
      break;
    }
    case "MeterValues": {
      const connectorId = toFiniteNumber(payload.connectorId);
      if (connectorId != null && connectorId > 1) {
        sendResult(cp, msgId, {});
        break;
      }
      handleMeterValues(cp, payload);
      sendResult(cp, msgId, {});
      pushState(api, cpId);
      scheduleSave();
      break;
    }
    case "DataTransfer":
      sendResult(cp, msgId, { status: "Accepted" });
      break;
    default:
      sendError(cp, msgId, "NotImplemented", `Action ${String(action).slice(0, 40)} is not implemented`);
      safeLog("debug", `Unsupported OCPP action from ${truncate(cpId)}: ${truncate(action)}`);
      break;
  }
}

function handleIncoming(cpId, msg, config) {
  const cp = chargePoints.get(cpId);
  if (!cp) return;
  cp.lastSeen = Date.now();
  if (!Array.isArray(msg) || msg.length < 3) return;
  const [type, id] = msg;
  if (typeof id !== "string" || !id || id.length > 64) return;

  if (type === CALL) {
    const cached = cp.seenCalls.get(id);
    if (cached) {
      sendRaw(cp.ws, cached);
      return;
    }
    const action = msg[2];
    const payload = msg[3];
    if (typeof action !== "string" || !action) {
      sendError(cp, id, "FormationViolation", "Invalid action");
      return;
    }
    onCall(cpId, id, action, isObj(payload) ? payload : {}, config || {});
    return;
  }

  if (type === CALLRESULT) {
    const payload = msg[2];
    const pending = cp.pending.get(id);
    if (pending) {
      clearTimeout(pending.timeout);
      cp.pending.delete(id);
      pending.resolve(isObj(payload) ? payload : {});
    }
    return;
  }

  if (type === CALLERROR) {
    const code = typeof msg[2] === "string" ? msg[2] : "GenericError";
    const description = typeof msg[3] === "string" ? msg[3] : "OCPP error";
    const pending = cp.pending.get(id);
    if (pending) {
      clearTimeout(pending.timeout);
      cp.pending.delete(id);
      pending.reject(new Error(`${code}: ${description}`));
    }
  }
}

function attachConnection(ws, req, config) {
  const cpId = extractChargePointId(req.url, config.pathPrefix || "/");
  if (!cpId) {
    try { ws.close(1008, "Invalid charge point id"); } catch (_) {}
    return;
  }
  if (!isAllowedCp(config || {}, cpId)) {
    safeLog("warn", `Rejected connection from non-allowed charge point: ${truncate(cpId)}`);
    try { ws.close(1008, "Charge point not allowed"); } catch (_) {}
    return;
  }
  if (!chargePoints.has(cpId) && chargePoints.size >= MAX_KNOWN_CPS) {
    try { ws.close(1013, "Too many charge points"); } catch (_) {}
    return;
  }
  if (wss && wss.clients && wss.clients.size > MAX_CLIENTS) {
    try { ws.close(1013, "Too many connections"); } catch (_) {}
    return;
  }

  const existing = chargePoints.get(cpId);
  if (existing && existing.ws && existing.ws !== ws) {
    try { existing.ws.close(1000, "Replaced by new connection"); } catch (_) {}
  }

  const cp = ensureCp(cpId, ws);
  cp.ws = ws;
  cp.online = true;
  cp.lastSeen = Date.now();
  cp.heartbeatIntervalSec = configuredHeartbeatInterval(config || {});
  if (!cp.connectorStatus || cp.connectorStatus === "Unavailable") cp.connectorStatus = "Unknown";

  registerOrUpdateDevice(savedApi, cpId);
  pushState(savedApi, cpId);
  safeLog("info", `Charge point connected: ${truncate(cpId)}`);

  ws.on("message", (data, isBinary) => {
    if (isBinary) {
      safeLog("warn", `Rejected binary OCPP message from ${truncate(cpId)}`);
      try { ws.close(1003, "Binary not supported"); } catch (_) {}
      return;
    }
    try {
      const text = Buffer.isBuffer(data) ? data.toString("utf8") : String(data);
      if (text.length > MAX_PAYLOAD) throw new Error("Message too large");
      handleIncoming(cpId, JSON.parse(text), config || {});
    } catch (err) {
      safeLog("warn", `Invalid OCPP message from ${truncate(cpId)}: ${truncate(err.message, 120)}`);
    }
  });

  ws.on("close", () => {
    const current = chargePoints.get(cpId);
    if (!current || current.ws !== ws) return;
    current.online = false;
    current.ws = null;
    current.transactionId = null;
    for (const [, p] of current.pending) {
      clearTimeout(p.timeout);
      try { p.reject(new Error("Charge point disconnected")); } catch (_) {}
    }
    current.pending.clear();
    pushState(savedApi, cpId);
    scheduleSave();
    safeLog("info", `Charge point disconnected: ${truncate(cpId)}`);
  });

  ws.on("error", (err) => {
    safeLog("warn", `WebSocket error for ${truncate(cpId)}: ${truncate(err.message, 120)}`);
  });
}

function startHeartbeatWatchdog() {
  if (heartbeatTimer) return;
  heartbeatTimer = setInterval(() => {
    const now = Date.now();
    for (const [cpId, cp] of chargePoints.entries()) {
      if (!cp.online || !cp.ws) continue;
      const intervalMs = Math.max(10, cp.heartbeatIntervalSec || 60) * 1000;
      if (cp.lastSeen && now - cp.lastSeen > intervalMs + HEARTBEAT_TOLERANCE_MS) {
        safeLog("warn", `Charge point ${truncate(cpId)} heartbeat timed out; closing connection`);
        try { cp.ws.close(1001, "Heartbeat timeout"); } catch (_) {}
      }
    }
  }, 15000);
  heartbeatTimer.unref();
}

function stopHeartbeatWatchdog() {
  if (heartbeatTimer) { clearInterval(heartbeatTimer); heartbeatTimer = null; }
}

function chargePointsSummary() {
  const list = [];
  for (const [cpId, cp] of chargePoints.entries()) {
    list.push({
      chargePointId: cpId,
      deviceId: cp.deviceId,
      name: cp.name || null,
      online: !!cp.online,
      connectorStatus: cp.connectorStatus || "Unknown",
      transactionId: cp.transactionId == null ? null : cp.transactionId,
      idTag: cp.tx.idTag ? cp.tx.idTag : null,
      heartbeatIntervalSec: cp.heartbeatIntervalSec || 60,
      lastSeen: cp.lastSeen || null,
      lastTxStart: cp.tx.startTime ? cp.tx.startTime : null,
      lastTxStop: cp.tx.stopTime ? cp.tx.stopTime : null,
      energyKWh: cp.meter.energy || 0,
    });
  }
  return list;
}

function wireActions(api) {
  return api.onAction(async (action) => {
    if (action === "testConfig") {
      const cfg = api.getConfig() || {};
      const port = Number(cfg.port) || 9000;
      const summary = chargePointsSummary();
      const connected = summary.filter((c) => c.online).length;
      const listening = !!(server && server.listening);
      if (!listening) return { ok: false, message: "OCPP server is not listening." };
      return {
        ok: true,
        message: `OCPP server listening on port ${port}. ${connected} charge point(s) connected, ${summary.length} known.`,
        chargePoints: summary,
        tls: !!(cfg.tlsKeyPath && cfg.tlsCertPath),
        auth: !!(cfg.basicAuthUser && cfg.basicAuthPassword),
      };
    }
    throw new Error(`unknown action: ${action}`);
  });
}

function wireCommands(api) {
  return api.onCommand(async (deviceId, key, value) => {
    const entry = getCpByDeviceId(deviceId);
    if (!entry) return;
    const [cpId, cp] = entry;
    if (key !== "on") return;
    if (!cp.online || !cp.ws || cp.ws.readyState !== cp.ws.OPEN) {
      throw new Error("Charge point is not connected");
    }

    const cfg = api.getConfig() || {};
    const connectorId = cp.connectorId || 1;
    if (value) {
      const res = await sendCall(cp, "RemoteStartTransaction", {
        connectorId,
        idTag: normalizeIdTag(cfg.idTag),
      });
      if (res && res.status && res.status !== "Accepted") {
        throw new Error(`RemoteStartTransaction ${res.status}`);
      }
      safeLog("info", `Requested start charging on ${truncate(cpId)}`);
    } else {
      if (cp.transactionId == null) {
        throw new Error("No active transaction to stop");
      }
      const res = await sendCall(cp, "RemoteStopTransaction", { transactionId: cp.transactionId });
      if (res && res.status && res.status !== "Accepted") {
        throw new Error(`RemoteStopTransaction ${res.status}`);
      }
      safeLog("info", `Requested stop charging on ${truncate(cpId)}`);
    }
  });
}

function createHttpServer(config) {
  if (config.tlsKeyPath && config.tlsCertPath) {
    const opts = {
      key: fs.readFileSync(config.tlsKeyPath),
      cert: fs.readFileSync(config.tlsCertPath),
    };
    if (config.tlsCaPath) opts.ca = fs.readFileSync(config.tlsCaPath);
    return https.createServer(opts);
  }
  return http.createServer();
}

function startServer(config) {
  return new Promise((resolve, reject) => {
    const port = config.port;
    const bindAddress = config.bindAddress;
    let httpServer;
    try {
      httpServer = createHttpServer(config);
    } catch (err) {
      reject(new Error(`Failed to create server/TLS context: ${err.message}`));
      return;
    }
    const wsServer = new WebSocketServer({
      noServer: true,
      maxPayload: MAX_PAYLOAD,
      handleProtocols: (protocols) => (protocols && protocols.has("ocpp1.6") ? "ocpp1.6" : false),
    });

    httpServer.on("upgrade", (req, socket, head) => {
      const reqProtocols = String(req.headers["sec-websocket-protocol"] || "")
        .split(",")
        .map((s) => s.trim())
        .filter(Boolean);
      if (!reqProtocols.includes("ocpp1.6")) {
        rejectUpgrade(socket, "400 Bad Request");
        return;
      }
      if (!checkBasicAuth(req, config)) {
        rejectUpgrade(socket, "401 Unauthorized", { "WWW-Authenticate": "Basic realm=\"OCPP\"" });
        return;
      }
      const cpId = extractChargePointId(req.url, config.pathPrefix || "/");
      if (!cpId) {
        rejectUpgrade(socket, "400 Bad Request");
        return;
      }
      if (!isAllowedCp(config || {}, cpId)) {
        rejectUpgrade(socket, "403 Forbidden");
        return;
      }
      wsServer.handleUpgrade(req, socket, head, (ws) => {
        wsServer.emit("connection", ws, req);
      });
    });

    wsServer.on("connection", (ws, req) => attachConnection(ws, req, config || {}));

    httpServer.on("error", (err) => {
      if (!server || server === httpServer) {
        safeLog("error", `OCPP server error: ${truncate(err.message, 120)}`);
        if (savedApi && !stopping) {
          try { savedApi.reportWarning("ocpp_server_error", `OCPP server error: ${err.message}`); } catch (_) {}
        }
      }
      if (!httpServer.listening) reject(err);
    });

    httpServer.listen(port, bindAddress, () => {
      server = httpServer;
      wss = wsServer;
      const scheme = (config.tlsKeyPath && config.tlsCertPath) ? "wss" : "ws";
      safeLog("info", `OCPP central system listening on ${scheme}://${bindAddress}:${port} (${normalizePrefix(config.pathPrefix || "/") || ""}/<chargePointId>)`);
      resolve();
    });
  });
}

async function stopServer() {
  stopHeartbeatWatchdog();
  const wsServer = wss;
  const httpServer = server;
  wss = null;
  server = null;

  for (const [, cp] of chargePoints) {
    for (const [, p] of cp.pending) {
      clearTimeout(p.timeout);
      try { p.reject(new Error("Plugin stopping")); } catch (_) {}
    }
    cp.pending.clear();
    if (cp.ws) {
      try { cp.ws.close(1001, "Plugin stopping"); } catch (_) {}
    }
    cp.ws = null;
    cp.online = false;
  }

  if (wsServer) {
    try { wsServer.close(); } catch (_) {}
  }
  if (httpServer) {
    await new Promise((resolve) => {
      try { httpServer.close(() => resolve()); } catch (_) { resolve(); }
      setTimeout(resolve, 500).unref?.();
    });
  }
}

module.exports = {
  async start(config, api) {
    stopping = false;
    savedApi = api;
    log = (level, msg) => api.log(level, `[OCPP] ${msg}`);
    disposeAction = wireActions(api);
    disposeCommand = wireCommands(api);

    if (chargePoints.size === 0) loadPersistedState();
    for (const [cpId] of chargePoints) {
      registerOrUpdateDevice(api, cpId);
      pushState(api, cpId);
    }

    let normalized;
    try {
      normalized = validateAndNormalizeConfig(config || {});
    } catch (err) {
      safeLog("error", `Invalid OCPP config: ${truncate(err.message, 120)}`);
      try { api.reportWarning("ocpp_invalid_config", `Invalid OCPP config: ${err.message}`); } catch (_) {}
      throw err;
    }

    try {
      await startServer(normalized);
      startHeartbeatWatchdog();
    } catch (err) {
      safeLog("error", `Failed to start OCPP server: ${truncate(err.message, 120)}`);
      try { api.reportWarning("ocpp_start_failed", `Failed to start OCPP server: ${err.message}`); } catch (_) {}
      throw err;
    }
  },

  async setConfig(config) {
    const api = savedApi;
    if (!api) return;
    const previousConfig = api.getConfig ? (api.getConfig() || {}) : {};
    let normalized;
    try {
      normalized = validateAndNormalizeConfig(config || {});
    } catch (err) {
      safeLog("error", `Invalid OCPP config: ${truncate(err.message, 120)}`);
      try { api.reportWarning("ocpp_invalid_config", `Invalid OCPP config: ${err.message}`); } catch (_) {}
      return;
    }

    try {
      await stopServer();
      await startServer(normalized);
      startHeartbeatWatchdog();
      for (const [cpId] of chargePoints) {
        registerOrUpdateDevice(api, cpId);
        pushState(api, cpId);
      }
    } catch (err) {
      safeLog("error", `Failed to apply config: ${truncate(err.message, 120)}`);
      try { api.reportWarning("ocpp_config_failed", `Failed to apply config: ${err.message}`); } catch (_) {}
      try {
        const prev = validateAndNormalizeConfig(previousConfig);
        await stopServer();
        await startServer(prev);
        startHeartbeatWatchdog();
      } catch (_) {}
    }
  },

  async stop() {
    stopping = true;
    flushSave();
    if (disposeCommand) { try { disposeCommand(); } catch (_) {} disposeCommand = null; }
    if (disposeAction) { try { disposeAction(); } catch (_) {} disposeAction = null; }
    await stopServer();
    stopping = false;
    savedApi = null;
    log = null;
  },
};
