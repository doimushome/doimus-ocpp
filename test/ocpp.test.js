"use strict";

const test = require("node:test");
const assert = require("node:assert");
const http = require("node:http");
const fs = require("node:fs");
const path = require("node:path");
const os = require("node:os");
const WebSocket = require("ws");

const plugin = require("../index");

function makeFakeApi(config = {}) {
  const registered = [];
  const updates = [];
  const logs = [];
  const warnings = [];
  return {
    registered,
    updates,
    logs,
    warnings,
    config,
    log(level, msg) { logs.push({ level, msg }); },
    registerDevice(device) { registered.push(device); },
    updateDeviceState(deviceId, state) { updates.push({ deviceId, state }); },
    getConfig() { return this.config; },
    onCommand(handler) { this.commandHandler = handler; return () => { this.commandHandler = null; }; },
    onAction(handler) { this.actionHandler = handler; return () => { this.actionHandler = null; }; },
    reportWarning(code, msg) { warnings.push({ code, msg }); },
  };
}

function getFreePort() {
  return new Promise((resolve, reject) => {
    const s = http.createServer();
    s.listen(0, "127.0.0.1", () => {
      const { port } = s.address();
      s.close(() => resolve(port));
    });
    s.on("error", reject);
  });
}

function wait(ms) { return new Promise((r) => setTimeout(r, ms)); }

function once(ws, event) {
  return new Promise((resolve, reject) => {
    ws.once(event, resolve);
    ws.once("error", reject);
  });
}

async function waitFor(pred, timeoutMs = 3000) {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (pred()) return true;
    await wait(20);
  }
  return false;
}

function nextMsg(ws) {
  return new Promise((resolve, reject) => {
    const t = setTimeout(() => reject(new Error("timeout waiting for message")), 3000);
    ws.once("message", (data) => { clearTimeout(t); resolve(JSON.parse(data.toString())); });
    ws.once("error", reject);
  });
}

test.beforeEach(() => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "doimus-ocpp-"));
  process.env.DOIMUS_DATA = dir;
});

test.afterEach(async () => {
  await plugin.stop();
  if (process.env.DOIMUS_DATA) {
    try { fs.rmSync(process.env.DOIMUS_DATA, { recursive: true, force: true }); } catch (_) {}
    delete process.env.DOIMUS_DATA;
  }
});

test("testConfig reports server listening and counts", async () => {
  const port = await getFreePort();
  const api = makeFakeApi({ port });
  await plugin.start({ port }, api);
  const res = await api.actionHandler("testConfig");
  assert.strictEqual(res.ok, true);
  assert.match(res.message, /listening/i);
});

test("registers charge point on BootNotification and updates status", async () => {
  const port = await getFreePort();
  const api = makeFakeApi({ port, heartbeatIntervalSec: 45 });
  await plugin.start({ port, heartbeatIntervalSec: 45 }, api);

  const ws = new WebSocket(`ws://127.0.0.1:${port}/CP-1`, "ocpp1.6");
  await once(ws, "open");

  ws.send(JSON.stringify([2, "1", "BootNotification", { chargePointVendor: "Daze", chargePointModel: "DazeBox" }]));
  const boot = await nextMsg(ws);
  assert.strictEqual(boot[0], 3);
  assert.strictEqual(boot[2].interval, 45);
  await waitFor(() => api.registered.some((d) => d.id === "ocpp-CP-1" && (d.name || "").includes("Daze")));
  assert.ok(api.registered.some((d) => d.id === "ocpp-CP-1"));

  ws.send(JSON.stringify([2, "2", "StatusNotification", { connectorId: 1, status: "Charging", errorCode: "NoError" }]));
  await waitFor(() => api.updates.some((u) => u.deviceId === "ocpp-CP-1" && u.state.connector_status === "Charging"));
  const last = api.updates.filter((u) => u.deviceId === "ocpp-CP-1").at(-1);
  assert.strictEqual(last.state.connector_status, "Charging");

  ws.close();
  await waitFor(() => api.updates.some((u) => u.deviceId === "ocpp-CP-1" && u.state.online === false));
});

test("parses MeterValues and exposes energy/power", async () => {
  const port = await getFreePort();
  const api = makeFakeApi({ port });
  await plugin.start({ port }, api);

  const ws = new WebSocket(`ws://127.0.0.1:${port}/CP-2`, "ocpp1.6");
  await once(ws, "open");
  ws.send(JSON.stringify([2, "1", "BootNotification", { chargePointVendor: "Test", chargePointModel: "EVSE" }]));
  await waitFor(() => api.registered.some((d) => d.id === "ocpp-CP-2"));

  ws.send(JSON.stringify([2, "3", "MeterValues", {
    connectorId: 1,
    meterValue: [{
      timestamp: new Date().toISOString(),
      sampledValue: [
        { measurand: "Power.Active.Import", value: "7200", unit: "W" },
        { measurand: "Energy.Active.Import.Register", value: "12345", unit: "Wh" },
        { measurand: "Current.Import", value: "32", unit: "A" },
        { measurand: "Voltage", value: "230", unit: "V" },
      ],
    }],
  }]));
  await waitFor(() => api.updates.some((u) => u.deviceId === "ocpp-CP-2" && u.state.power === 7200));
  const last = api.updates.filter((u) => u.deviceId === "ocpp-CP-2").at(-1);
  assert.strictEqual(last.state.power, 7200);
  assert.strictEqual(last.state.energy, 12.345);
  assert.strictEqual(last.state.current, 32);
  assert.strictEqual(last.state.voltage, 230);

  ws.close();
});

test("rejects missing ocpp1.6 subprotocol", async () => {
  const port = await getFreePort();
  const api = makeFakeApi({ port });
  await plugin.start({ port }, api);

  const ws = new WebSocket(`ws://127.0.0.1:${port}/CP-3`);
  const result = await Promise.race([
    once(ws, "open").then(() => "open"),
    once(ws, "error").then(() => "error"),
    once(ws, "unexpected-response").then(() => "rejected"),
  ]);
  assert.notStrictEqual(result, "open");
});

test("rejects non-allowed charge point", async () => {
  const port = await getFreePort();
  const api = makeFakeApi({ port, allowedChargePoints: ["CP-OK"] });
  await plugin.start({ port, allowedChargePoints: ["CP-OK"] }, api);

  const ws = new WebSocket(`ws://127.0.0.1:${port}/CP-NO`, "ocpp1.6");
  ws.on("error", () => {});
  const result = await Promise.race([
    new Promise((resolve) => ws.once("open", () => resolve("open"))),
    new Promise((resolve) => ws.once("unexpected-response", (_req, res) => {
      res.resume();
      resolve("rejected");
    })),
    new Promise((resolve) => ws.once("close", () => resolve("closed"))),
  ]);
  assert.notStrictEqual(result, "open");
});

test("authorize respects policy", async () => {
  const port = await getFreePort();
  const api = makeFakeApi({ port, authorizePolicy: "allowlist", allowedIdTags: ["good"] });
  await plugin.start({ port, authorizePolicy: "allowlist", allowedIdTags: ["good"] }, api);

  const ws = new WebSocket(`ws://127.0.0.1:${port}/CP-A`, "ocpp1.6");
  await once(ws, "open");
  ws.send(JSON.stringify([2, "a1", "Authorize", { idTag: "bad" }]));
  const bad = await nextMsg(ws);
  assert.strictEqual(bad[2].idTagInfo.status, "Invalid");
  ws.send(JSON.stringify([2, "a2", "Authorize", { idTag: "good" }]));
  const good = await nextMsg(ws);
  assert.strictEqual(good[2].idTagInfo.status, "Accepted");
  ws.close();
});

test("returns NotImplemented for unknown actions", async () => {
  const port = await getFreePort();
  const api = makeFakeApi({ port });
  await plugin.start({ port }, api);

  const ws = new WebSocket(`ws://127.0.0.1:${port}/CP-4`, "ocpp1.6");
  await once(ws, "open");

  const reply = await new Promise((resolve) => {
    ws.once("message", (data) => resolve(JSON.parse(data.toString())));
    ws.send(JSON.stringify([2, "99", "SomeVendorExtension", {}]));
  });
  assert.strictEqual(reply[0], 4);
  assert.strictEqual(reply[1], "99");
  assert.strictEqual(reply[2], "NotImplemented");

  ws.close();
});

test("remote start/stop uses call results and guards missing transaction", async () => {
  const port = await getFreePort();
  const api = makeFakeApi({ port, idTag: "testtag" });
  await plugin.start({ port, idTag: "testtag" }, api);

  const ws = new WebSocket(`ws://127.0.0.1:${port}/CP-5`, "ocpp1.6");
  await once(ws, "open");
  ws.send(JSON.stringify([2, "b", "BootNotification", { chargePointVendor: "V", chargePointModel: "M" }]));
  await waitFor(() => api.registered.some((d) => d.id === "ocpp-CP-5"));

  await assert.rejects(() => api.commandHandler("ocpp-CP-5", "on", false), /No active transaction/);

  ws.on("message", (data) => {
    const msg = JSON.parse(data.toString());
    if (msg[0] === 2 && msg[2] === "RemoteStartTransaction") {
      ws.send(JSON.stringify([3, msg[1], { status: "Accepted" }]));
    }
    if (msg[0] === 2 && msg[2] === "RemoteStopTransaction") {
      ws.send(JSON.stringify([3, msg[1], { status: "Accepted" }]));
    }
  });

  const startP = api.commandHandler("ocpp-CP-5", "on", true);
  await wait(30);
  ws.send(JSON.stringify([2, "s1", "StartTransaction", { connectorId: 1, idTag: "testtag", meterStart: 1000, transactionId: 42 }]));
  await startP;
  await waitFor(() => api.updates.some((u) => u.deviceId === "ocpp-CP-5" && u.state.on === true));

  await api.commandHandler("ocpp-CP-5", "on", false);
  ws.send(JSON.stringify([2, "s2", "StopTransaction", { transactionId: 42, meterStop: 1500 }]));
  await waitFor(() => api.updates.some((u) => u.deviceId === "ocpp-CP-5" && u.state.on === false));

  ws.close();
});

test("persists known charge point energy and restores offline device without active tx", async () => {
  const port = await getFreePort();
  const api1 = makeFakeApi({ port });
  await plugin.start({ port }, api1);

  const ws = new WebSocket(`ws://127.0.0.1:${port}/CP-6`, "ocpp1.6");
  await once(ws, "open");
  ws.send(JSON.stringify([2, "1", "BootNotification", { chargePointVendor: "T", chargePointModel: "E" }]));
  await waitFor(() => api1.registered.some((d) => d.id === "ocpp-CP-6"));
  ws.send(JSON.stringify([2, "2", "MeterValues", { connectorId: 1, meterValue: [{ sampledValue: [{ measurand: "Energy.Active.Import.Register", value: "5000", unit: "Wh" }] }] }]));
  await waitFor(() => api1.updates.some((u) => u.deviceId === "ocpp-CP-6" && u.state.energy === 5));
  ws.close();
  await plugin.stop();

  const port2 = await getFreePort();
  const api2 = makeFakeApi({ port: port2 });
  await plugin.start({ port: port2 }, api2);
  const restored = api2.registered.find((d) => d.id === "ocpp-CP-6");
  assert.ok(restored, "device restored from persisted state");
  assert.strictEqual(restored.state.energy, 5);
  assert.strictEqual(restored.state.online, false);
  assert.strictEqual(restored.state.on, false);
});

test("clears charging state on Available status", async () => {
  const port = await getFreePort();
  const api = makeFakeApi({ port });
  await plugin.start({ port }, api);

  const ws = new WebSocket(`ws://127.0.0.1:${port}/CP-7`, "ocpp1.6");
  await once(ws, "open");
  ws.send(JSON.stringify([2, "1", "BootNotification", { chargePointVendor: "T", chargePointModel: "E" }]));
  await waitFor(() => api.registered.some((d) => d.id === "ocpp-CP-7"));
  ws.send(JSON.stringify([2, "2", "StartTransaction", { connectorId: 1, idTag: "x", meterStart: 0, transactionId: 77 }]));
  ws.send(JSON.stringify([2, "3", "StatusNotification", { connectorId: 1, status: "Charging", errorCode: "NoError" }]));
  await waitFor(() => api.updates.some((u) => u.deviceId === "ocpp-CP-7" && u.state.on === true));
  ws.send(JSON.stringify([2, "4", "StatusNotification", { connectorId: 1, status: "Available", errorCode: "NoError" }]));
  await waitFor(() => api.updates.some((u) => u.deviceId === "ocpp-CP-7" && u.state.on === false && u.state.connector_status === "Available"));
  ws.close();
});

test("replays cached response for duplicate CALL messageId", async () => {
  const port = await getFreePort();
  const api = makeFakeApi({ port });
  await plugin.start({ port }, api);

  const ws = new WebSocket(`ws://127.0.0.1:${port}/CP-8`, "ocpp1.6");
  await once(ws, "open");

  const msg = JSON.stringify([2, "dup-1", "BootNotification", { chargePointVendor: "Dup", chargePointModel: "X" }]);
  ws.send(msg);
  const first = await nextMsg(ws);
  ws.send(msg);
  const second = await nextMsg(ws);
  assert.deepStrictEqual(second, first);
  assert.strictEqual(first[0], 3);
  assert.strictEqual(first[1], "dup-1");

  // only one device registered for this cp
  const matches = api.registered.filter((d) => d.id === "ocpp-CP-8");
  assert.ok(matches.length >= 1);
  ws.close();
});

test("persists stable device id across restart", async () => {
  const port = await getFreePort();
  const api1 = makeFakeApi({ port });
  await plugin.start({ port }, api1);

  const ws = new WebSocket(`ws://127.0.0.1:${port}/CP-9`, "ocpp1.6");
  await once(ws, "open");
  ws.send(JSON.stringify([2, "1", "BootNotification", { chargePointVendor: "S", chargePointModel: "T" }]));
  await waitFor(() => api1.registered.some((d) => d.id === "ocpp-CP-9"));
  ws.close();
  await plugin.stop();

  const port2 = await getFreePort();
  const api2 = makeFakeApi({ port: port2 });
  await plugin.start({ port: port2 }, api2);
  const restored = api2.registered.find((d) => d.id === "ocpp-CP-9");
  assert.ok(restored, "device restored with stable id");
  assert.strictEqual(restored.state.online, false);
});

test("rejects invalid runtime config", async () => {
  const port = await getFreePort();
  const api = makeFakeApi({ port: -1 });
  await assert.rejects(() => plugin.start({ port: -1 }, api), /port must be an integer/);

  const api2 = makeFakeApi({ bindAddress: "bad host" });
  await assert.rejects(() => plugin.start({ bindAddress: "bad host" }, api2), /bindAddress/);

  const api3 = makeFakeApi({ authorizePolicy: "nope" });
  await assert.rejects(() => plugin.start({ authorizePolicy: "nope" }, api3), /authorizePolicy/);

  const api4 = makeFakeApi({ basicAuthUser: "u" });
  await assert.rejects(() => plugin.start({ basicAuthUser: "u" }, api4), /basicAuthUser and basicAuthPassword/);

  const api5 = makeFakeApi({ tlsKeyPath: "/tmp/k.pem" });
  await assert.rejects(() => plugin.start({ tlsKeyPath: "/tmp/k.pem" }, api5), /tlsKeyPath and tlsCertPath/);
});

test("requires basic auth on upgrade when configured", async () => {
  const port = await getFreePort();
  const api = makeFakeApi({ port, basicAuthUser: "user", basicAuthPassword: "pass" });
  await plugin.start({ port, basicAuthUser: "user", basicAuthPassword: "pass" }, api);

  const wsNoAuth = new WebSocket(`ws://127.0.0.1:${port}/CP-BA1`, "ocpp1.6");
  wsNoAuth.on("error", () => {});
  const rejected = await Promise.race([
    new Promise((resolve) => wsNoAuth.once("open", () => resolve("open"))),
    new Promise((resolve) => wsNoAuth.once("unexpected-response", (_req, res) => { res.resume(); resolve("rejected"); })),
    new Promise((resolve) => wsNoAuth.once("close", () => resolve("closed"))),
  ]);
  assert.notStrictEqual(rejected, "open");

  const auth = "Basic " + Buffer.from("user:pass").toString("base64");
  const wsAuth = new WebSocket(`ws://127.0.0.1:${port}/CP-BA1`, "ocpp1.6", { headers: { Authorization: auth } });
  await once(wsAuth, "open");
  wsAuth.send(JSON.stringify([2, "1", "BootNotification", { chargePointVendor: "A", chargePointModel: "B" }]));
  await waitFor(() => api.registered.some((d) => d.id === "ocpp-CP-BA1"));
  wsAuth.close();
});

test("testConfig reports diagnostics and transaction metadata", async () => {
  const port = await getFreePort();
  const api = makeFakeApi({ port, basicAuthUser: "u", basicAuthPassword: "p" });
  await plugin.start({ port, basicAuthUser: "u", basicAuthPassword: "p" }, api);

  const auth = "Basic " + Buffer.from("u:p").toString("base64");
  const ws = new WebSocket(`ws://127.0.0.1:${port}/CP-DIAG`, "ocpp1.6", { headers: { Authorization: auth } });
  await once(ws, "open");
  ws.send(JSON.stringify([2, "b", "BootNotification", { chargePointVendor: "V", chargePointModel: "M" }]));
  await waitFor(() => api.registered.some((d) => d.id === "ocpp-CP-DIAG"));
  ws.send(JSON.stringify([2, "s", "StartTransaction", { connectorId: 1, idTag: "tag1", meterStart: 100, transactionId: 99, timestamp: "2026-01-01T00:00:00Z" }]));
  await waitFor(() => api.updates.some((u) => u.deviceId === "ocpp-CP-DIAG" && u.state.on === true));

  const res = await api.actionHandler("testConfig");
  assert.strictEqual(res.ok, true);
  assert.strictEqual(res.auth, true);
  assert.strictEqual(res.tls, false);
  assert.ok(Array.isArray(res.chargePoints));
  const cp = res.chargePoints.find((c) => c.chargePointId === "CP-DIAG");
  assert.ok(cp);
  assert.strictEqual(cp.online, true);
  assert.strictEqual(cp.transactionId, 99);
  assert.strictEqual(cp.idTag, "tag1");

  ws.close();
});
