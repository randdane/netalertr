# netalertr spec

`netalertr` is a small Rust service on `homelab`. It polls `dream` every 5
minutes, sends an ntfy alert for each MAC it has not seen before, keeps a 90-day
event log, and answers agents over a read-only API. It replaces NetAlertX
(127 MiB anonymous memory; the aim is under 5 MiB, unproven).

## Scope

**In:** the 5-minute poll, new-MAC alerts, the event log, vendor from UniFi's
`oui`, a randomized-MAC flag, and `GET /`, `/devices`, `/devices/{mac}`,
`/events`, `/health`.

**Out:** web UI, online/offline status and down alerts, scanners, API writes,
UniFi network hardware (switches, APs, `dream`'s own ports), which is not in either
client list, and device fields not listed here. Names are read from `dream` and never edited or
stored here.

**Callers:** agents on `sys76` and `homelab`, not `kennel`.

## Repo rules

The repo stays private and local for now and is meant to go public later, so
nothing may enter its history that could not be published:

- Fixtures use invented data: locally administered MACs, documentation-range IPs
  (`192.0.2.0/24`), made-up names. Never captured responses.
- `dream`'s URL, the domain and all tokens come from the environment.
- Documents record measurements as counts, never client data.

## Source data

Read with GET from `dream`'s Network API, 2026-10-30, application version
10.6.109:

| Endpoint | Clients | Used for |
|---|---|---|
| `/api/s/default/rest/user` | 58, offline included | Discovering MACs; `name`, `hostname`, `oui`, `first_seen`, `last_seen`, `last_ip`, `last_connection_network_name` |
| `/api/s/default/stat/sta` | 18 to 20, active only | Live `ip`, `network`, optional `vlan`, current `last_seen` |

What those reads showed, and what follows from each:

- `rest/user` `last_seen` trailed `stat/sta` by 22 minutes to 61 days on active
  clients. An active client's `last_seen` comes from `stat/sta`; any other is
  labelled approximate.
- `oui` was empty on 19 of 58, `first_seen` null on 1, `last_ip` empty on 2, and
  `vlan` absent on 6 of 20. Absent, null and empty all parse as "unknown".
- `network` was on all 20 active clients and `vlan` was not, so the network name
  identifies a network and `vlan` is optional.
- `last_connection_network_name` had 6 distinct values against 4 VLANs, so
  network names are data, not a fixed list.
- `dream` holds clients last seen up to 2,041 days ago; no limit is established.

## Credentials

- **UniFi:** key from `UNIFI_API_KEY`, sent as `X-API-KEY`. It belongs to the
  local-only account `netalertr` on `dream`, Network view only. Tested 2026-10-30:
  both endpoints return 200, the role reads `is_super: false`,
  `site_role: readonly`, and one `PUT rest/user/<nonexistent id>` returned
  `403 api.err.NoPermission`. Only that one write path was tried, and the key can
  also read firewall rules and the OS user list, so it is still sensitive.
- **ntfy:** its own user with write-only access to `homelab-alerts`.
- **API:** one bearer token, `API_TOKEN`, compared in constant time.
- No secret is logged, stored in the state file, or placed in a response.
- **TLS to `dream`:** verification is off, as NetAlertX has it, because `dream`
  presents its own certificate. An attacker on the LAN path could capture the
  read-only key. This is accepted for now.

## Poll

Runs at start and then every 300 seconds. A poll is **good** only if both
endpoints succeed.

A poll **fails** on a timeout, an HTTP error, non-JSON, `meta.rc` other than `ok`,
an empty list from either endpoint, or every record lacking a valid `mac`. An empty
list is not believable: `dream` keeps clients for years and `homelab` is always
active. A failed poll changes nothing: not the store, the alerts or the snapshot.

A good poll:

1. Lowercases MACs. Skips and counts records without a valid MAC. Ignores unknown
   fields.
2. Merges both lists into the in-memory snapshot, with `stat/sta` values winning.
3. Finds changes against the store, on a copy of the state.
4. Saves the copy atomically if anything changed, then swaps it in. If the save
   fails, the in-memory state stays as it was, nothing is sent, and the next good
   poll tries again.

`new` only means "not in the store", and MACs are never removed, so a failed or
shortened list cannot make a known device look new. The one risk is a partial
baseline, covered below.

### First run

With `seeded` false, the first good poll with no skipped records records every MAC
from both lists, sends no alerts and writes no events. Any other poll leaves it
unseeded.

A short but valid list would still seed, and each client it left out would then
raise a false alert when it returned. That costs noise, not a missed device. So the
deployment checks the baseline right after seeding: `netalertr_compare.py` must show
no NetAlertX MAC missing beyond the named exceptions, and the store must hold clients from all four VLANs.

### Events

| Type | Trigger | Alerts |
|---|---|---|
| `new` | MAC in either list and not in the store | Yes |
| `ip_changed` | `stat/sta` `ip` is present and differs from the stored IP | No |
| `network_changed` | `stat/sta` `network` or `vlan` is present and differs from the stored value; includes `vlan` when given | No |

- Changes are read from `stat/sta` only, because `rest/user` may lag. A client that
  joins and leaves between polls logs no change until it next appears.
- A missing value is never a change. If the stored value is unknown, the first
  real value fills it without an event.
- A new MAC's stored IP, network and VLAN come from `stat/sta`, or else `rest/user`
  (which has no VLAN).
- Alias and hostname changes are not events.
- Randomized MACs (bit `0x02` of the first octet set) follow the same rules and
  carry the flag.

There is no per-device throttle. The rough worst case, 20 active clients changing
IP daily, is 1,800 events in 90 days. The side-by-side run reports events per MAC,
and a throttle is added only if a device really flaps.

## Store

One JSON file at `STATE_PATH` (default `/data/state.json`), written with
write, fsync, rename, fsync of the directory, as in `life-queue-reminders`.
Measured in a scratch build at 1,000 synthetic events: 102 KB, 1.1 ms to write and
1.8 ms to load, with a 0.34 MB binary against 1.34 MB with bundled SQLite. Measured
on tmpfs, so disk sync cost is excluded.

**Saved:** `seeded` and the time of seeding; each known MAC with the time first recorded, last IP, network
and VLAN; the event log; the outbox.

**Not saved:** names, hostnames, `oui`, `last_seen`. They live in memory from the
latest good poll.

- Rewritten only on change, so a quiet poll causes no disk write.
- Events older than 90 days are pruned on each good poll.
- The log is capped at 5,000 events, oldest dropped. Reaching the cap means the
  change rules need another look. `// ponytail:` marks this as the point to
  reconsider SQLite.
- A corrupt file stops the service. Starting blank would silently lose known
  devices.
- Losing the volume means a silent new baseline on the next good poll and a lost
  event log.

## Alert delivery

1. One atomic save records the new MAC, its `new` event and an outbox entry (MAC
   and queued time).
2. After that save, each entry is sent as one ntfy message.
3. On a 2xx from ntfy, the entry is removed, the `new` event's `alerted_at` is set,
   and the state saved. A device is alerted only once `alerted_at` is set.

| Case | Behaviour |
|---|---|
| ntfy down or refusing | Entry stays; retried every 60 seconds with no limit |
| Waiting over 1 hour | `/health` reports `alerts_stuck` |
| Restart with entries waiting | They survive and send right after the state loads, without waiting for `dream` |
| Crash after ntfy accepts, before the save | One repeat on restart. ntfy cannot de-duplicate, and a repeat beats a loss. Accepted by the owner |
| Crash before the first save | Nothing was recorded, so the next poll finds the MAC and alerts |

Text is built at send time, which keeps names off disk. It uses the latest snapshot,
or the stored IP and network if no poll has succeeded since the restart. The title
names `netalertr`. The body has MAC, name or hostname, vendor, IP, network
and the randomized flag, with "unknown" for anything missing.

## API

Every path except `/` needs `Authorization: Bearer <API_TOKEN>`; otherwise 401.
Only GET is accepted; anything else gets 405. Times are epoch seconds. Unknown
values are `null`.

| Path | Answer |
|---|---|
| `GET /` | Plain-text API description, without auth. Holds no data |
| `GET /devices` | All known devices. 503 until this process's first good poll |
| `GET /devices/{mac}` | One device; any case accepted. 400 if malformed, 404 if unknown, 503 as above |
| `GET /events?since=<epoch>` | Events at or after `since`, oldest first. No `since` returns all kept. 400 if malformed |
| `GET /health` | Below |

**Device fields:** `mac`, `name`, `hostname`, `vendor`, `ip`, `network`, `vlan`,
`first_seen`, `last_seen`, `last_seen_approx`, `randomized`, `active`, `on_dream`.
A known MAC that `dream` no longer lists has `on_dream: false` and only its stored
values. `/devices` also carries `as_of`, the time of the snapshot, so a caller can
judge its age after failed polls.

`first_seen` is `dream`'s value, or `null`. Vendor comes from `oui` only, with no
bundled table.

**Event fields:** `at`, `mac`, `type`, `from`, `to`, `vlan`, and `alerted_at` on
`new` events.

## Health

`status` is `ok` (200) or `degraded` (503), with `reasons`, `last_good_poll`,
`last_error` and `counts`: known MACs, clients per endpoint, skipped records,
per-field coverage, outbox size and oldest age, events kept. `last_error` is a fixed
class such as `http_401`, so it cannot carry a secret. Health holds no client data.

| Reason | When |
|---|---|
| `stale` | Over 30 minutes since the later of process start and the last good poll |
| `seeding` | Unseeded and over 30 minutes since process start; replaces `stale` |
| `list_shrunk` | `rest/user` under half the highest count since the last healthy poll, kept in memory, until the count is back to at least half of it. Processing continues |
| `schema_changed:<field>` | `oui` or `last_ip` empty on every `rest/user` record, or `ip` or `network` empty on every `stat/sta` record. Processing continues, since new-MAC alerts still work |
| `alerts_stuck` | An outbox entry older than 1 hour |
| `store_failed` | The last save failed |
| `events_capped` | The log is at its cap. **Reported with 200**, because it is not an outage |

A partial drop in a field's coverage shows in the counts but does not degrade.

`netalertr --healthcheck` calls local `/health` with the token from its environment,
prints a one-line reason, and exits non-zero on anything but 200. The image's
`HEALTHCHECK` uses it.

## Deployment shape

Same as `life-queue-reminders`: a static musl binary in a `FROM scratch` image,
user `10001`, a named volume at `/data`, built from a commit and copied with
`docker save | ssh`. HTTPS uses `ureq` 2 with `rustls` and `ring`, which needs `gcc`
in the build stage. A spike on 2026-10-30 read `stat/sta` from a container on `sys76`
with the view-only key: 1.72 MB image, 392 kB anonymous memory, 1.7 MB peak.

Stack `stacks/netalertr` in the `homelab` repo:

- `x-homelab`: `host: always-on`, `exposure: lan`, `data: replaceable`,
  `lifecycle: developing` until promoted.
- `read_only`, `cap_drop: ALL`, a memory limit, no published port.
- On `edge`, for Caddy and ntfy.
- A gated vhost with the usual `remote_ip` line. **No Authentik:** this is an API
  with no interactive login, secured by its bearer token. The reason goes in the
  README and the commit.
- The volume is registered with the backup stack, the backup container is recreated
  so it archives the new set, and `check_backups.py` passes on `homelab`.
- A Kuma monitor on `/`, with no token: Kuma stores headers as plain text in a
  backed-up database, so the token stays out of it. It proves the service answers;
  degraded states are reported by `status.py`. Owner's decision, 2026-10-31.

`status.py` runs `docker exec netalertr /netalertr --healthcheck` and reports the
printed reason, guarded by `has_run_here`. It holds no token. If the command cannot
run, it reports that it could not ask. Proved with a deliberately bad key, which
must be reported after 30 minutes.

Changes to the `homelab` repo are proposed in the plan, not made as part of this
design.

## Side-by-side run and cutover

Both services alert to `homelab-alerts`, told apart by title. `netalertr_compare.py`
in the stack, read-only and modelled on `reminders_compare.py`, prints:

- every MAC in NetAlertX's device table, read through a WAL-safe copy, missing from
  `netalertr`. NetAlertX's own interface MAC and the network hardware listed in the
  stack's `.env` are the expected exceptions, each named when excused. Excusing hardware
  was the owner's decision on 2026-10-31: new hardware does not alert from `netalertr`;
- every device NetAlertX added after the seed time without a `new` event here;
- every `new` event here unknown to NetAlertX, for explanation;
- every `new` event without `alerted_at`, and the outbox size;
- events per MAC.

The compare shows `netalertr`'s delivery only. NetAlertX's is judged by the owner
seeing both pushes for the real new device.

**Tests during the run:**

- A new device. If none has come naturally by day 7, the owner joins one on demand.
- That device connected for under 5 minutes, between polls. The result is recorded
  either way.
- A container restart: no alerts, nothing lost.
- A bad UniFi key: `status.py` reports it, and nothing is falsely new.
- A bad ntfy token, later restored: exactly one alert arrives, with `alerts_stuck`
  after an hour. The shared ntfy service is left alone.
- `dream` unreachable, by a bad URL: nothing is falsely new.

**The run ends when all are true:**

1. At least 7 days have passed since seeding.
2. The latest compare has no unexplained difference, and the outbox is empty.
3. At least one real new device alerted from both.
4. The tests above passed, and an agent on each of `sys76` and `homelab` read the API.
5. Memory is measured and recorded in `resource-savings.md`. Missing 5 MiB does not
   block cutover.

A miss means fix, redeploy and restart the 7-day clock. A run that reaches two weeks
without passing stops and goes back to the owner.

**Cutover needs separate approval.** It removes NetAlertX's stack, vhost and
`status.py` check. Its volume and its UniFi key are kept for 30 days, tracked in
life-queue.

**Rollback in those 30 days:** revert the cutover commit, restoring the stack, vhost
and check; start it; then verify a successful UniFi import and a delivered alert.

**After 30 days:** the volume is deleted and the key NetAlertX really uses is
confirmed and revoked, since copies remain in existing backups until they age out.
From then on, a rollback also needs a fresh key.

## Done when

Tests cover first run, new MAC, known MAC and UniFi being unreachable, which must
not look like every device being new. Then a real new device alerts from both, and
nothing NetAlertX did is missed.

## Not established

- How quickly a new client reaches `rest/user`. Reading both lists covers the delay
  for active clients.
- Whether a device that joins and leaves between polls appears. Tested in the run.
- Whether UniFi retains offline clients indefinitely.
- That every write path refuses this key; one was tried.
- The memory target for the whole service, measured on `homelab`.
- NetAlertX's device table schema, read during deployment before the compare is
  trusted.
