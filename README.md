# netalertr

Polls a UniFi controller every 5 minutes, sends an ntfy alert for each MAC it has
not seen before, keeps a 90-day event log, and answers agents over a read-only
API. It is meant to replace NetAlertX. The design is `docs/spec.md`; the build
plan is `docs/plan.md`.

**Not deployed.** The draft stack files are in `deploy/stack/`.

## Rules

| Event | Result |
|---|---|
| MAC in either client list and not in the store | `new` event, one ntfy alert |
| `stat/sta` IP differs from the stored one | `ip_changed` event, no alert |
| `stat/sta` network or VLAN differs from the stored one | `network_changed` event, no alert |

- A poll is good only if both endpoints answer with a non-empty, valid list. A failed
  poll changes nothing, so an outage cannot make known devices look new.
- **First run** records every MAC and sends nothing.
- **Store:** one JSON file at `STATE_PATH`, replaced atomically. Names, hostnames,
  vendors and last-seen times are never written to disk. A corrupt file stops the
  service rather than starting blank.
- **Alerts:** written to an outbox before sending, removed after ntfy accepts, retried
  every minute.
- **API:** `GET /` (no auth), `/devices`, `/devices/{mac}`, `/events?since=`,
  `/health`, all with `Authorization: Bearer <API_TOKEN>`.
- **Health:** `/health` is 503 when stale, unseeded, shrunk, schema-changed, stuck or
  failing to save. `netalertr --healthcheck` prints the reason and exits 1.

## Limits

- **One repeat is possible:** a crash between ntfy accepting an alert and the state
  write sends it again after restart.
- **TLS to the controller is not verified**, because it presents its own certificate.
  A host on the network path could capture the read-only key.
- Losing the volume means a silent new baseline and a lost event log.
- The event log is capped at 5,000 events.
- No web UI, no offline alerts, no writes.

## Environment

`UNIFI_URL` (the base through `/proxy/network`), `UNIFI_API_KEY`, `NTFY_URL`,
`NTFY_TOPIC`, `NTFY_TOKEN`, `API_TOKEN`; optional `PORT` (8080), `POLL_SECS` (300),
`DRAIN_SECS` (60), `HTTP_TIMEOUT_SECS` (15), `STATE_PATH` (`/data/state.json`).
Secrets come only from the environment and are not logged or stored.

## Test and build

```bash
cargo test
docker build -t netalertr:dev .
bash deploy/smoke.sh
```
