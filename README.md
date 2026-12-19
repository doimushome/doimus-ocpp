# doimus-ocpp

Doimus plugin that runs an **OCPP 1.6J (JSON over WebSocket)** central system so EV chargers — including Daze chargers, which expose OCPP as their only third-party integration route — can connect to your Doimus hub.

## How it works

The plugin starts a WebSocket server on your hub. Each charger connects as an OCPP charge point at:

```
ws://<hub-ip>:<port>/<chargePointId>
```

If TLS is configured, use `wss://...` instead. If HTTP Basic auth is configured, the charger must present the matching credentials on the WebSocket upgrade.

When a charge point connects and sends `BootNotification`, the plugin registers it as a device in Doimus and tracks its status and metering (power, energy, current, voltage). You can start/stop charging from the app (sent as `RemoteStartTransaction` / `RemoteStopTransaction`).

## Setup

1. Install the plugin from the Doimus app (**Add plugin**) or via the API.
2. Open **Configure** and set the listen port (default `9000`) and, if needed, the bind address.
3. In your charger’s configuration, set the OCPP server / central system URL to `ws://<hub-ip>:<port>/<chargePointId>` (use a stable charge point ID configured on the charger, e.g. the serial number). Select **OCPP 1.6J** (JSON/WebSocket) if the charger asks for a version.
4. Ensure the charger can reach the hub on the chosen port (same LAN/firewall rules apply).
5. Once the charger connects, it appears in the dashboard.

## Config

| Field | Required | Description |
|---|---|---|
| Listen port | no | TCP port for the OCPP server (default `9000`). |
| Bind address | no | Interface/address to listen on (default `0.0.0.0`, all interfaces). Set to a specific IP or `127.0.0.1` to restrict exposure (advanced). |
| Path prefix | no | Optional URL path prefix (advanced, default `/`). |
| Default idTag | no | Authorization tag used for `RemoteStartTransaction`, OCPP IdToken max 20 chars (advanced, default `doimus`). |
| Heartbeat interval | no | Seconds returned in `BootNotification.conf` and used for liveness checks (advanced, default `60`, 10–3600). |
| Allowed charge point IDs | no | If set, only these charge point IDs may connect; empty allows any (trusted LAN, advanced). |
| Authorize policy | no | `accept` (default), `reject`, or `allowlist` (accept only `allowedIdTags`) for `Authorize` requests (advanced). |
| Allowed idTags | no | IdTags accepted when Authorize policy is `allowlist` (advanced). |
| Upgrade basic auth user/password | no | Optional HTTP Basic auth required on the WebSocket upgrade (advanced). Set both together. |
| TLS key/cert/CA path | no | Optional PEM paths to enable `wss://` (advanced). Key and cert must be set together. |

## Devices

| Device | Type | Capabilities |
|---|---|---|
| EV Charger (`ocpp-<chargePointId>`) | `car_charger` | `on` (charging), `online`, `outlet_in_use`, `power` (W), `energy` (kWh, cumulative), `current` (A), `voltage` (V), `connector_status` |

## Behavior and safety notes

- **Protocol:** OCPP 1.6J JSON/WebSocket only; the server requires subprotocol `ocpp1.6`, enforces a max message size, validates message envelopes, and returns `NotImplemented` for unsupported actions. Duplicate CP→CS CALL `messageId`s are deduplicated by replaying the cached response (bounded cache) to avoid double-processing retries.
- **Config:** runtime configuration is validated/normalized on start and on config changes (invalid values are rejected and reported instead of starting with a bad config).
- **Scope:** single-connector/aggregate model (commands target connector 1). Multi-connector chargers may need further adaptation.
- **Transactions & state:** remote stop requires a known active transaction and checks the charger’s response status. `StopTransaction` is treated as authoritative for ending a transaction; active charging state is also cleared on `Available`/`Finishing`/`Faulted` status, on disconnect, and is not restored as active while offline after restart. Transaction metadata (idTag and timestamps) is tracked and exposed in diagnostics.
- **Heartbeat:** the server advertises the configured heartbeat interval in `BootNotification.conf` and enforces liveness against it (with tolerance).
- **Persistence:** known charge points, stable device IDs, cumulative energy, and basic transaction metadata are persisted under `$DOIMUS_DATA/doimus-ocpp-state.json` (atomic, best-effort) and restored on restart as offline with no presumed active transaction until the charger reconnects.
- **Exposure & auth:** by default the server listens on all interfaces and accepts `Authorize` (suitable for trusted LANs). Restrict `bindAddress`, use `allowedChargePoints` and/or `authorizePolicy`, and optionally require HTTP Basic auth on upgrade and/or enable TLS (`wss://`) via PEM paths. For untrusted networks, still prefer a trusted network boundary or hardened TLS/proxy setup.
- **Resources & diagnostics:** connection/known-charge-point/pending-call limits and a heartbeat timeout are enforced to reduce resource exhaustion and stale connections. Device IDs are disambiguated and kept stable across restarts. The `testConfig` action reports listening state plus per-charge-point status (connected, last seen, tx/connector, heartbeat, energy, auth/TLS flags).

## Supported OCPP actions

- **Charge point → central system:** `BootNotification`, `Heartbeat`, `StatusNotification`, `Authorize`, `StartTransaction`, `StopTransaction`, `MeterValues`, `DataTransfer` (accepted)
- **Central system → charge point:** `RemoteStartTransaction`, `RemoteStopTransaction` (if supported by the charger)

## Tests

```bash
npm ci
npm test
```

## License

MIT — see [LICENSE](./LICENSE).
