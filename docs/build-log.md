# Build log

Departures from `docs/plan.md`, and failures. Counts only; no client data.

## Step 1: `parse_list` and `parse_sta`

- `parse_list` returns `Result<(Vec<Client>, usize), PollError>`, not
  `Result<Vec<Client>, PollError>`. The `usize` is the number of records skipped for a
  missing or invalid MAC, which `bad_mac_is_skipped_and_counted` and the spec's health
  counts need.
- `parse_sta` was added. Both share one parser. `parse_list` is for `rest/user` and maps
  `last_ip` and `last_connection_network_name` to `ip` and `network`. `parse_sta` is for
  `stat/sta` and reads only `ip` and `network`, because the spec takes changes from
  `stat/sta` alone and `rest/user` values lag. Extra test: `stat_sta_ignores_rest_user_spellings`.
- `#![allow(dead_code)]` sits at the top of `src/main.rs` while pieces are unwired.
  It must be gone by the end of Step 8.

## Step 2: state and atomic save

- `Core::save` is `save(&self, state: &State)`, not `save(&self)`. Step 3 works on a
  clone and Step 5 saves a clone before swapping it in, so the save must write the
  state it is given. `Core::load` takes only the path: there is no timezone here.
- `Core` holds `path` and `state` only.
- `State` also defines `Known`, `Event` and `Outbox`, with the spec's saved fields. `Event` uses
  `kind` in Rust and serializes as `type`; `alerted_at` is omitted unless set.
- `state_file_holds_no_transient_fields` builds `State` from parsed clients with
  marker values in `name`, `hostname`, `oui` and `last_seen`, through
  `Known::from_client`, then checks the saved bytes. `apply` does not exist yet; Step 3's
  tests cover the same property through it.

## Step 3: apply a good poll

- `Core::apply(&self, users, stas, skipped, now)` returns `Changed { state, changed }`:
  the plan names only the return type, so the clone and the flag are fields of it.
  `self` is untouched; the caller saves `state` when `changed`, then swaps it in.
- `changed` is also true when a first real value fills an unknown stored one, and when
  pruning or the cap removes events, so those get saved.
- An unseeded poll with `skipped > 0` returns the state unchanged: no seed, no prune.
- A `network_changed` event carries the network names in `from` and `to` (equal when only
  the VLAN moved) and the new VLAN in `vlan`. A network and VLAN change in one poll is one
  event. Events older than 90 days go; an event exactly 90 days old stays.
- Extra tests beyond the plan's list: none.

## Codex review, Step 3

| Finding | Severity | Ruling |
|---|---|---|
| `Core::save` with a bare filename: its parent is `Some("")`, so the directory open failed after the rename | medium | Fixed. `parent_dir` treats an empty parent as `.`, and the directory is opened before the rename. Test `save_to_bare_filename_succeeds` checks the helper and opens the directory it returns, rather than saving into the shared cwd |
| `network_changed` event carried `t.vlan.or(k.vlan)`, a stale stored VLAN | medium | Fixed. The event carries only the VLAN `stat/sta` gave; the stored VLAN is unchanged. Test `network_change_without_vlan_has_null_event_vlan` |
| A path to a false `new` alert or a lost known device | none found | Confirmed by reading `apply`: MACs are never removed, `new` means absent from the store, and an unseeded poll with skipped records changes nothing |

Coordinator finding, fixed: `merged()` took a new MAC's VLAN from `rest/user` as a
fallback, but the spec says `rest/user` has no VLAN. It now comes from `stat/sta` only.
Test `new_mac_ignores_vlan_from_rest_user`. No existing test relied on the old behaviour.

## Step 4: snapshot and device view

- `merge_lists(users, stas, as_of) -> Snapshot` and `device_json(mac, &Known, &Snapshot)`.
  The snapshot holds the merged clients, the set of active MACs and `as_of`. Merging is per
  field: any value `stat/sta` has replaces `rest/user`'s, and what it lacks stays.
- `last_seen_approx` is `!active`, so a device no longer on `dream` (whose `last_seen` is
  null) reports `true`. The spec says only "any other is labelled approximate".
- A device no longer on `dream` shows stored `ip`, `network` and `vlan`; name, hostname, vendor,
  `first_seen` and `last_seen` are null. `first_seen` is never our own `first_recorded`.
- The list endpoint's `as_of` and the 503 rule belong to Step 7.

## Step 5: alert delivery

- `build_alert(mac, &Known, Option<&Snapshot>) -> Alert { title, body }` and
  `Core::drain(snap, now, send) -> Drained { sent, store_failed }`. The plan gives `drain(send_fn)`;
  the snapshot and `now` are parameters because the text comes from the snapshot and
  `alerted_at` needs a time. `store_failed` is returned, not held in `Core`, so existing
  `Core` literals stay as they are; Step 6/8 fold it into the health state.
- Added `Core::commit(Changed)`: saves the clone when `changed`, then swaps it in; on a
  failed save the state is untouched. The poll path is `apply`, `commit`, then `drain`, so a
  send can only follow a successful save of the new MAC.
- `drain` stops at the first refusal (the rest would fail the same way, each costing a
  timeout) and at the first failed ack save.
- A failed ack save no longer repeats the alert. `Core` keeps in-memory `acks`
  `(mac, accepted_at)`; each drain first applies them to a clone and saves, and on a failed
  save returns `store_failed` without sending. Only a restart loses them, which is the
  spec's accepted single repeat. `Core::new(path, state)` replaced the struct literals in the
  tests, a mechanical change with no assertion touched.
- Crash windows are tested by restoring an earlier saved file and reloading; the binary has
  no fault-injection code. Save failures are made by removing the state directory.

## Codex review, Step 5

| Finding | Severity | Ruling |
|---|---|---|
| A failed ack save resent the alert on every drain with no crash, beyond the spec's single repeat | medium | Fixed with in-memory pending acks, settled at the start of each drain. Test `ack_save_failure_sends_once_across_failures_and_recovery`. A poll's `commit` while acks are pending keeps them and sends nothing: `commit_during_pending_acks_keeps_them_and_sends_nothing` |
| Order of save and send | none | No defects, verified by reading `drain` and `commit`: a send follows only a saved MAC (`commit` saves before the swap and drain reads the swapped state), and the entry leaves the outbox only after the ack save |

## Step 6: health

- The plan's `health(now)` is `Core::health(&self, now)`, since the counts come from the state
  and the rest from `Core.health`, a `Health` struct of in-memory facts. `Core::commit` and
  `Core::drain` update `store_failed` themselves, so no caller can forget to: a failed save sets
  it, any attempted save that works clears it, and a commit with nothing to save touches nothing.
  `Drained.store_failed` is kept as well.
- The poll code in Step 8 must call `Health::record_good(users, stas, skipped, now)` or
  `Health::record_error(&err)`, and set `health.started_at` from the clock at start. It defaults to 0.
- `PollError` gained `Http(u16)`, `Timeout` and `Network`, all carrying no text. `last_error`
  is one of `not_json`, `bad_rc`, `empty_list`, `all_bad_macs`, `http_<code>`, `timeout`, `network`.
  A good poll clears it.
- `list_shrunk`: the highest count restarts at each healthy poll, so a slow decline (each poll
  at least half of the one before) never flags; 58, 20, 20 flags both 20s. Exactly half is healthy.
- `events_capped` is the only reason that leaves the status `ok` and the code 200; it still
  appears in `reasons`.
- Counts: `known_macs`, `rest_user_clients`, `stat_sta_clients`, `skipped_records` (both lists),
  `coverage` (`rest_user` and `stat_sta`, a count per field), `outbox_size`,
  `outbox_oldest_age_secs` (null when empty), `events_kept`. Before a first good poll the
  client and coverage counts are 0.
- `schema_changed:<field>` uses `last_ip` for `rest/user`'s IP and `ip` for `stat/sta`'s.

## Step 7: API

- `route(method, url, auth, core, now)` as planned. `Core` gained `snapshot: Option<Snapshot>`
  (`None` until this process's first good poll) and `api_token: String` (never saved or sent).
  Step 8 must set both. `drain` still takes `snap` as a parameter, so Step 8 passes a clone or
  the snapshot taken out of `Core` to avoid borrowing `self` twice.
- **Order:** `/` first (GET gives the text, anything else 405, no token). Every other path checks the
  token before the method, so an unauthenticated POST gets 401 and learns nothing; with a valid
  token, a non-GET gets 405 even on a path that does not exist; unknown paths get 404 only
  after both. An empty configured `API_TOKEN` accepts nothing.
- `ct_eq` runs over the longer input and folds the length difference in; only the token's length
  can show. The `Bearer` scheme is matched case-insensitively.
- For `/devices/{mac}` the order is 400, then 503, then 404, as the spec lists them.
- `/devices` returns `{"as_of", "devices": [...]}` for every known MAC, in MAC order; a single
  device is the bare object. `/events` returns `{"events": [...]}`, sorted by `at` (stable).
  The spec fixes neither envelope.
- `since` must be digits only and fit an `i64`; `""`, `-5`, `1.5`, `" 5"` and overflow are 400.
- Error bodies are fixed `{"error": "<class>"}` strings; nothing from the request is echoed.
- A `new` event always shows `alerted_at` (null until alerted); other events omit it.

## Step 8: wire it up

- `#![allow(dead_code)]` is gone. `Drained` and `Core::drain` are now `#[cfg(test)]`, as is
  `Known::from_client`: the service runs the two halves of a drain itself, and the tests
  keep the one-call form.
- **Locking.** One `Arc<Mutex<Core>>`, never held across network I/O. A poll fetches both
  endpoints with no lock, then locks to apply, commit and set the snapshot. A drain is
  `begin_drain` under the lock (settles pending acks, builds the alert texts), every ntfy send
  with no lock, then `settle` under the lock again for each accepted entry. The HTTP handler
  locks only to run `route`, which does no I/O. So a stalled ntfy or `dream` cannot block `/health`.
- **No lost update.** Every state change (a poll's commit, a drain's ack) clones and saves the
  *current* state under the lock, never a copy taken earlier, so neither can overwrite the other.
  Between `begin_drain` and `settle` a poll may add new outbox entries; `settle` removes only
  the entry it sent. There is one poll thread and one drain thread, so no entry is sent twice
  concurrently.
- `Core::drain` was split into `begin_drain(snap)` and `settle(entry, now)`; behaviour and all
  earlier drain tests are unchanged. The drain thread wakes early after a poll that leaves an
  outbox entry, and otherwise runs every `DRAIN_SECS`; its first pass runs at once.
- A failed poll records only its class (`Health::record_error`); a good poll sets the snapshot
  and `record_good`, even if its save failed (then `store_failed` shows and nothing is sent).
- ntfy: a plain `ureq` agent with a 15 s timeout, `Authorization: Bearer`, and the text in the
  JSON body (priority 4), so a non-ASCII name never touches a header. `NoVerify` is on the `dream`
  agent only, whose timeout is `HTTP_TIMEOUT_SECS`.
- Logs carry fixed classes only: `poll failed: <class>`, `ntfy send failed: <class>`,
  `save state failed`, and the startup line. No MAC, name, address or token is logged.
  `no_token_in_logs_or_state` checks the three tokens and client data.
- `--healthcheck` prints one line (`ok`, `ok: events_capped`, `degraded: <reasons>`, or
  `could not ask: ...`) and exits 0 only on a 200.
- The HTTP server handles requests one at a time, as in the precedent.
- Timeouts are classed by walking the error's source chain for an `io::Error` of kind
  `TimedOut` or `WouldBlock`; proved by `hanging_dream_times_out_and_changes_nothing`.
- `tests/restart.rs`: fake `dream` and ntfy share one `tiny_http` server (a thread per request,
  so a hanging one does not stall the rest). "dream unreachable" is `127.0.0.1:1`, which refuses
  connections and cannot be taken by another test. `unifi_unreachable_makes_nothing_new` restarts
  the service against the live fake for the "returns with the same list" half, since a
  connection-refused fake cannot come back inside one process. Waiting-alert fixtures are queued
  just now, since an entry over an hour old would report `alerts_stuck`.
- Flakiness: the service's own port is picked then released, so under load another test could
  take it and the service would exit at once. `start` now retries on a new port. After that, 18
  runs of the end-to-end suite three at a time, and several serial runs, had no failure.

## Codex review, Step 8

| Finding | Severity | Ruling |
|---|---|---|
| ntfy non-2xx counted as delivery: with `redirects(0)` ureq 2.12.1 returns a 3xx as `Ok`, and with redirects on it follows 301/302/303 as a GET, so a 200 from the target also looked delivered (checked in ureq's `unit.rs`) | high | Fixed. The ntfy agent has `redirects(0)` and `publish` requires 200..=299; anything else keeps the entry with class `http_<code>`. Test `ntfy_redirect_is_not_delivery` (302 and 307, with a reachable redirect target proving nothing was followed, then exactly one delivery once ntfy is up) |
| `Health::record_good` moved the `list_shrunk` baseline on a poll that had a schema reason | medium | Fixed. The baseline moves only on a poll with neither `list_shrunk` nor `schema_changed`. Test `list_shrunk_baseline_holds_through_schema_degraded_polls` |
| `sigkill_restart_does_not_repeat_delivered_alerts` did not compare state across the restart | medium | Fixed by adding assertions only: `known` (with a device absent from the returning lists), `seeded_at`, `events` and `alerted_at` are equal before and after |
| No test of an outage and recovery in one process | medium | Fixed. `unifi_outage_and_return_in_one_process_makes_nothing_new` (500s, then a hang, then recovery) asserts `known`, `events`, the outbox and the alert count are unchanged. `unifi_unreachable_makes_nothing_new` is kept as it was |
| Auth, secrets, locking | none | No findings |

Coordinator finding, high, fixed: ureq strips only `Authorization` on a redirect, so the `dream`
agent could have forwarded `X-API-KEY` to a redirect target. The `dream` agent now has
`redirects(0)` and a non-2xx answer is `PollError::Http(code)`. Test
`dream_redirect_fails_poll_and_does_not_follow` (302 on `rest/user`, 307 on `stat/sta`; the
target gets no request, the poll fails with `http_302` and `http_307`, nothing changes).

## Step 9: image and draft stack files

- Image `netalertr:dev`: 2.02 MB (as `docker image ls` reports).
- Checks run: `cargo test` (83 unit, 16 end-to-end, all pass), `docker build`, compare
  `--self-test`, `bash -n` and `shellcheck` on both scripts (clean; one SC2029 disabled
  on purpose, since the remote command is built on the client), `bash deploy/smoke.sh`
  (uid 10001, state seeded in a fresh volume under `--read-only --cap-drop ALL
  no-new-privileges --memory 32m`, `--healthcheck` exit 0; container, volume and fake
  gone afterwards). The deploy script was not run.
- The MAC grep prints nothing. Test fixtures use `02:00:00:00:00:xx`; those that need
  another first octet (the randomized-bit cases and the non-randomized alert case) are
  built at runtime by `mac_with_first_octet`, so the grep cannot see them. They are
  invented values of the form `<octet>:00:00:00:00:01`. Done in a follow-up commit.
- The Docker gateway worked for the fake; no firewall issue.
- `EXPECTED_NETWORKS` in the compare holds placeholders and the compare fails while they
  do; the other NetAlertX constants are assumptions for Part 2.

## Codex review, Step 9

| Finding | Severity | Ruling |
|---|---|---|
| ntfy password in `docker exec`'s arguments | medium | Fixed. Exported as `NTFY_PASSWORD`, passed as `-e NTFY_PASSWORD`, then unset |
| Write-only ACL applied only on user creation | medium | Fixed. Applied on every deploy |
| Compare passes on empty or partial data | medium | Fixed. An empty NetAlertX table fails; devices with no first-connection time are counted and fail. Self-tests for both |
| Compare opens the source database read-write | medium | Fixed. `mode=ro` URI; only the temp copy is writable. The self-test runs the same snippet against a bad temp path (non-zero exit, no file created) and a good one |
| Deploy allows untracked source | medium | Fixed. `--untracked-files=no` dropped |
| No tests for alias change and alerting during a schema change | low | Fixed. `alias_and_hostname_change_is_not_an_event` and `new_device_still_alerts_during_schema_change`; both passed on first run, so they add coverage and no behaviour changed |
| Test of the 300 s and 60 s defaults | low | Rejected: they are single literals, so a test would restate them or wait out the real intervals |
| Image and compose restrictions | none | No findings |

## Part 2 gate, 2026-10-31

Read from the running NetAlertX: 35 devices; table and columns as assumed; text
timestamps in the assumed format. Corrections to the compare:

- UTC is confirmed by measurement: the newest timestamp reads as 127 s old in UTC.
- The own-MAC key is `NETALERTX_MAC`, not `NETALERTX_OWN_MAC`.
- Its `/tmp` is a mode-1700 tmpfs, so the copy runs as user `netalertx`, and `docker cp`
  cannot read a tmpfs (tested), so the copy comes out through `exec cat`.
- Departure: the expected network names live in the stack's `.env`, not a constant, so
  they stay out of a repo meant to go public.

## Baseline, 2026-10-31

Seeded 58 MACs, 0 events, empty outbox, clients on all four networks. The compare found
2 NetAlertX MACs missing, both UniFi hardware rather than clients. The owner chose to
excuse them over polling `stat/device`; the spec records it. The list is in the stack's
`.env`, `NETALERTR_EXCUSED_MACS`, so no real MAC enters this repo.

## Kuma, 2026-10-31

The monitor probes `/` with no token, by the owner's decision, so the API token stays
out of Kuma's database. Spec and plan updated.
