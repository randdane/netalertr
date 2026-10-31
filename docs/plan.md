# netalertr plan

Implements `docs/spec.md`, which wins if the two disagree. Part 1 can run
unattended overnight on `sys76`. Part 2 is daytime work with the owner.

Versions read 2026-10-30: cargo and rustc 1.99.1, Docker 29.9.2, `ureq` 2.12.1 and
`tiny_http` 0.12.0 in `life-queue-reminders`' lockfile. The musl target is not
installed on `sys76`, so musl builds happen only through Docker. `ureq` 3 exists;
stay on 2, as the spike and the precedent do.

## Part 1: unattended build

### Rules

- **May:** create and commit in this repo, read the `homelab` repo, run tests and
  builds on `sys76`.
- **May not:** push, deploy, touch `homelab` or `dream`, change the `homelab` repo,
  or create or edit DNS and Caddy. Do not read any token file: tests use fakes only.
- One commit per step, with `cargo test` passing. Write the listed tests first and
  see them fail. The one exception is the failure log below.
- Fixtures are invented: MACs `02:00:00:00:00:xx`, IPs in `192.0.2.0/24`, names like
  `test-device`.
- Stop when a step fails twice for the same reason, or when Step 9 is done. Leave
  the failing command and output in `docs/build-log.md`, commit that file alone, and
  leave the broken code uncommitted. Do not re-send a report.
- Commit messages end with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

Code goes in one file, `src/main.rs`, plus `tests/restart.rs`, as in
`life-queue-reminders`. Reuse that repo's `Core::load`, `save`, `env`, `healthcheck`
and test helpers by copying and adapting them.

### Step 0: scaffold

The repo already exists, with `docs/` committed. Create `.gitignore` (`target/`), `.dockerignore` (`target/`), `Cargo.toml`, and
`src/main.rs` with an empty `main`.

```toml
[package]
name = "netalertr"
version = "0.1.0"
edition = "2024"

[dependencies]
rustls = { version = "0.23", default-features = false, features = ["ring", "std", "tls12"] }
serde = { version = "1", features = ["derive"] }
serde_json = "1"
tiny_http = "0.12"
ureq = { version = "2", default-features = false, features = ["json", "tls"] }

[profile.release]
opt-level = "z"
lto = true
codegen-units = 1
panic = "abort"
strip = true
```

Check: `cargo test`.

### Step 1: parse responses

`parse_list(body) -> Result<Vec<Client>, PollError>` and MAC handling. `Client`
holds optional `name`, `hostname`, `oui`, `first_seen`, `last_seen`, `ip`, `network`,
`vlan`; `rest/user`'s `last_ip` and `last_connection_network_name` map to `ip` and
`network`. Empty strings and nulls become `None`. Unknown fields are ignored.

Tests:

- `empty_null_and_absent_fields_are_unknown`
- `unknown_fields_are_ignored`
- `mac_is_lowercased`
- `bad_mac_is_skipped_and_counted`
- `randomized_bit_is_read_from_first_octet`
- `meta_rc_not_ok_fails`, `non_json_fails`, `empty_list_fails`, `all_bad_macs_fails`

### Step 2: state and atomic save

`State { seeded, seeded_at, known, events, outbox }`, with `Core::load` and
`Core::save` as in the precedent. The default path is `/data/state.json`.

Tests:

- `missing_file_starts_unseeded`
- `corrupt_file_refuses_to_start`
- `save_then_load_round_trips`
- `state_file_holds_no_transient_fields`, with a distinct marker each for name,
  hostname, `oui` and `last_seen`, all absent from the saved bytes

### Step 3: apply a good poll

`Core::apply(users, stas, skipped, now) -> Changed`. Works on a clone; the caller
saves and then swaps.

Tests:

- `first_run_records_everyone_without_alerting`
- `first_run_includes_macs_only_in_stat_sta`
- `first_run_with_skipped_records_does_not_seed`
- `new_mac_writes_event_and_outbox`
- `new_mac_only_in_stat_sta_is_new`
- `known_mac_writes_nothing`
- `known_mac_missing_from_lists_is_kept_and_not_new`
- `shortened_list_makes_nothing_new`
- `ip_change_from_stat_sta_is_logged_without_alert`
- `network_change_is_logged_without_alert`
- `vlan_change_same_network_is_network_changed`
- `rest_user_difference_is_not_a_change`
- `missing_value_is_not_a_change`
- `first_real_value_fills_without_event`
- `unchanged_poll_needs_no_save`
- `events_over_90_days_are_pruned`
- `event_cap_drops_oldest_at_5000`

Mark the cap with a `// ponytail:` comment naming SQLite as the upgrade.

### Step 4: snapshot and device view

Merge the lists with `stat/sta` winning. Build device JSON with `active`,
`on_dream`, `last_seen_approx`, `randomized`, `vendor`.

Tests:

- `stat_sta_wins_for_active_clients`
- `offline_last_seen_is_approx`, `active_last_seen_is_not_approx`
- `mac_no_longer_on_dream_has_stored_values_only`
- `empty_oui_gives_null_vendor`
- `first_seen_comes_from_dream_or_is_null`
- `device_json_has_exactly_the_spec_fields`, for an active, an offline and a
  no-longer-listed device

### Step 5: alert delivery

`build_alert`, `drain(send_fn)`. For each entry, in this order: send; on acceptance,
clone the state, remove the entry and set `alerted_at`; save the clone; swap it in. A
send happens only after a successful save of the new MAC. Crash windows are tested by
reloading an earlier saved file, so the binary needs no fault-injection code.

Tests:

- `refused_alert_stays_in_outbox`
- `accepted_alert_sets_alerted_at_and_empties_outbox`
- `save_failure_sends_nothing`
- `alert_body_has_fields_and_randomized_flag`
- `alert_without_snapshot_uses_stored_values_and_unknown`
- `alert_title_names_netalertr`
- `reload_from_before_ack_save_sends_again_once`, the accepted repeat
- `reload_from_before_first_save_finds_mac_and_alerts`
- `ack_save_failure_keeps_entry_and_reports_store_failed`

### Step 6: health

`health(now) -> (u16, Value)`. Time is a parameter so tests need no sleeping.

Tests, one per reason, each asserting the status code:

- `fresh_poll_is_ok`, `stale_after_30_minutes`, `at_30_minutes_is_not_stale`
- `restart_starts_the_stale_clock`
- `seeding_replaces_stale`
- `list_shrunk_latches_against_highest_count`, using counts 58, 20, 20, and
  `list_shrunk_clears_when_recovered`
- `schema_changed_names_the_field`, for each of `oui`, `last_ip`, `ip`, `network`
- `partial_coverage_does_not_degrade`
- `alerts_stuck_after_one_hour`
- `store_failed_is_degraded`
- `events_capped_stays_200`
- `health_holds_no_client_data`
- `last_error_is_a_fixed_class`
- `health_has_every_count_field`

### Step 7: API

`route(method, url, auth, core, now) -> (status, content_type, body)`, tested
without sockets. Compare tokens in constant time with a small XOR loop.

Tests:

- `root_needs_no_token_and_holds_no_data`
- `missing_and_wrong_token_get_401`, for every other path
- `non_get_gets_405`
- `devices_503_before_first_good_poll`
- `devices_serves_last_snapshot_after_failed_poll_with_as_of`
- `device_lookup_accepts_any_case`, `malformed_mac_400`, `unknown_mac_404`
- `events_since_filters_oldest_first`, `events_no_since_returns_all`,
  `malformed_since_400`
- `no_token_appears_in_any_response`, with markers for all three tokens, error
  responses included
- `event_json_has_exactly_the_spec_fields`, for each event type
- `times_are_epoch_and_unknowns_null`

### Step 8: wire it up, end to end

`run()`: read env, load state, start the HTTP server, then the poll thread and the
60-second drain thread, whose first pass runs at once. So a stalled ntfy cannot hold up
health. The ntfy agent is a separate plain `ureq` agent with a 15-second timeout. `--healthcheck` prints one reason line and
exits 1 on anything but 200.

TLS: use the `NoVerify` verifier from the spike, below. It applies to the `dream`
agent only. Requests to `dream` have a 15-second timeout.

```rust
#[derive(Debug)]
struct NoVerify(Arc<crypto::CryptoProvider>);
impl ServerCertVerifier for NoVerify {
    fn verify_server_cert(&self, _: &CertificateDer, _: &[CertificateDer], _: &ServerName, _: &[u8], _: UnixTime) -> Result<ServerCertVerified, Error> { Ok(ServerCertVerified::assertion()) }
    fn verify_tls12_signature(&self, m: &[u8], c: &CertificateDer, d: &DigitallySignedStruct) -> Result<HandshakeSignatureValid, Error> { crypto::verify_tls12_signature(m, c, d, &self.0.signature_verification_algorithms) }
    fn verify_tls13_signature(&self, m: &[u8], c: &CertificateDer, d: &DigitallySignedStruct) -> Result<HandshakeSignatureValid, Error> { crypto::verify_tls13_signature(m, c, d, &self.0.signature_verification_algorithms) }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> { self.0.signature_verification_algorithms.supported_schemes() }
}
// Imports: rustls::client::danger::*, rustls::pki_types::*, rustls::*
let p = Arc::new(crypto::ring::default_provider());
let cfg = ClientConfig::builder_with_provider(p.clone())
    .with_safe_default_protocol_versions().unwrap()
    .dangerous().with_custom_certificate_verifier(Arc::new(NoVerify(p)))
    .with_no_client_auth();
let agent = ureq::AgentBuilder::new().tls_config(Arc::new(cfg)).build();
```

The spike already proved the verifier against `dream` itself, so TLS gets no local
test; the plain ntfy agent shows by construction that the verifier is `dream`-only.

**Environment:** required `UNIFI_URL` (the base through `/proxy/network`),
`UNIFI_API_KEY`, `NTFY_URL`, `NTFY_TOPIC`, `NTFY_TOKEN`, `API_TOKEN`; optional `PORT`
(8080), `POLL_SECS` (300), `DRAIN_SECS` (60), `HTTP_TIMEOUT_SECS` (15), `STATE_PATH`. The `*_SECS` exist
for the tests.

`tests/restart.rs` runs the real binary against a fake `dream` and fake ntfy on
`tiny_http`, over plain HTTP, with `POLL_SECS=1`, `DRAIN_SECS=1`:

- `first_run_then_new_mac_alerts_once`
- `known_mac_does_not_alert`
- `unifi_unreachable_makes_nothing_new`, starting seeded with `dream`'s fake down,
  asserting no alert, then a return with the same list and still no alert
- `unifi_unreachable_on_first_run_stays_unseeded`
- `one_endpoint_failing_changes_nothing`
- `ntfy_down_then_up_delivers_exactly_once`
- `sigkill_with_waiting_alert_delivers_once_after_restart_while_dream_is_down`
- `sigkill_restart_does_not_repeat_delivered_alerts`
- `no_token_in_logs_or_state`, capturing stdout and stderr, with all three tokens as
  markers and `dream`'s fake returning 401
- `polls_at_start_both_paths_with_key_header`, asserting both endpoint paths and
  `X-API-KEY` on the fake
- `hanging_dream_times_out_and_changes_nothing`, with an optional `HTTP_TIMEOUT_SECS`
  set to 1
- `hanging_ntfy_does_not_block_health`, with a saved outbox
- `healthcheck_flag_exits_nonzero_when_degraded`

### Step 9: image and draft stack files

`Dockerfile`, from the precedent, with `apk add --no-cache musl-dev gcc`, the binary
and paths renamed, and `ENV PORT=8080 STATE_PATH=/data/state.json`.

`README.md`, following the precedent's sections: rules, limits, environment, test and
build.

Draft in `deploy/stack/`, for copying to `stacks/netalertr/` in Part 2:

- **`compose.yaml`**: modelled on the `reminders` service in
  `stacks/life-queue/compose.yaml`: image `netalertr:${NETALERTR_TAG:?}`, `pull_policy: never`, `read_only`, `cap_drop: [ALL]`,
  `no-new-privileges`, limit `32M`, volume `data:/data`, network `edge` only,
  `--healthcheck` with `start_period: 5s`, the backup label, no `ports:` key, and the
  `x-homelab` block from the spec. `netalertr` is the container name. Every secret uses `${VAR:?}`.
- **`.env.example`**: blank secrets with a generation command for `API_TOKEN`
  (`openssl rand -hex 32`), and `UNIFI_URL=https://<dream>/proxy/network`.
- **`netalertr-deploy.sh`**: modelled on `reminders-deploy.sh`, `set -euo pipefail`,
  in this order, working for first install and for redeploy:
  1. Refuse a dirty local tree; build; `docker save | pv | ssh`.
  2. On the host: fail if `git status --porcelain` in `/opt/homelab` is non-empty, then
     `git pull --ff-only`, which brings the new stack directory.
  3. Under `umask 077`, create `.env` if absent, then `chmod 600`. Add each variable
     only if missing: `UNIFI_URL` (`DREAM_URL` from the caller), `NTFY_URL=http://ntfy:80`,
     `NTFY_TOPIC=homelab-alerts`, and `API_TOKEN` from `openssl rand -hex 32`.
  4. Create the write-only ntfy user and token once, as the precedent does.
  5. Send the key over ssh's **stdin**, never in an argument, and write it only if
     `UNIFI_API_KEY=` is missing or `ROTATE_KEY=1`. The remote script is the ssh command
     string, since stdin carries the key.
  6. Set `NETALERTR_TAG`; `docker compose up -d` in this stack only.
  It never echoes a value. Check with `bash -n` and `shellcheck` if installed.
- **`netalertr_compare.py`**: modelled on `reminders_compare.py`, read-only with
  `--self-test` on synthetic fixtures, covering the spec's list. State comes from
  `docker cp netalertr:/data/state.json -`, a tar stream to unpack. NetAlertX's database
  comes from SQLite's backup API, run inside its container, which has Python, to a file
  under `/tmp`, then `docker cp` and delete. Table `Devices`, columns `devMac` and
  `devFirstConnection`, the timestamp parser, and `NETALERTX_OWN_MAC` from its `.env` are
  **assumptions**, in constants at the top, confirmed in Part 2. Reporting: fail on any
  missing MAC except `NETALERTX_OWN_MAC`, which is named when excused. VLAN coverage comes
  from the stored networks in `state.json`: known MACs per network name, compared
  to the four expected names held in a constant filled in on `homelab`; an unexpected name
  is printed, not failed.
- **`README.md`**: what, why, URL, what will bite you, what is unverified, and the
  Authentik exemption: a bearer-authenticated API with no interactive login.
- **`deploy/smoke.sh`** (not copied to the stack): builds nothing. Runs `netalertr:dev` with a fresh named volume and the
  compose restrictions (`--read-only --cap-drop ALL --security-opt no-new-privileges`,
  `--memory 32m`), against a small Python fake of `dream` and ntfy on the host's Docker
  gateway. Asserts the process runs as `10001`, state appears in the volume after seeding,
  `/netalertr --healthcheck` exits 0 under `docker exec`, then removes the container and
  volume. It uses invented data only.

Checks, all of which must run:

```bash
cargo test
docker build -t netalertr:dev .
docker image ls netalertr:dev --format '{{.Size}}'
python3 deploy/stack/netalertr_compare.py --self-test
bash -n deploy/stack/netalertr-deploy.sh
bash deploy/smoke.sh
git grep -nE '([0-9a-f]{2}:){5}[0-9a-f]{2}' -- ':!docs' | grep -v '02:00:00:00:00:'
```

The last must print nothing. Record the image size in `docs/build-log.md`. **Stop.**

### Morning check

Judge by tests and commits, not the run's report:

```bash
cd ~/Projects/_personal/netalertr && git log --oneline && git status --short && cargo test 2>&1 | tail -3
```

## Part 2: daytime deployment

Follows `docs/adding-a-stack.md` and the deploy checklist. 🛑 means the owner approves
or does it. Every step needs the go-ahead in that session: approval of this plan is not
approval to deploy.

### Before

**Save first:** the current public DNS record set as JSON and the Pi-hole local
records, to the scratch area, plus the `homelab` repo's commit before this work.

**Rollback, side-by-side phase.** NetAlertX is untouched throughout. In this order:

1. On `homelab`: `cd /opt/homelab/stacks/netalertr && docker compose down`, keeping the
   volume.
2. On `sys76`: revert the commits in the `homelab` repo and push; on `homelab`, pull.
3. 🛑 `cd /opt/homelab/stacks/caddy && docker compose up -d --force-recreate caddy`.
4. 🛑 `cd /opt/homelab/stacks/backup && docker compose up -d --force-recreate`.
5. 🛑 Remove the Kuma monitor and the two DNS records.
6. Check: `ssh homelab 'cd /opt/homelab && ~/.local/bin/uv run scripts/check_backups.py && ~/.local/bin/uv run scripts/check_monitors.py && ~/.local/bin/uv run scripts/status.py'`,
   and that NetAlertX's vhost still answers.

**Blast radius.** `netalertr` itself is isolated. The shared touches are Caddy and
the backup container, each recreated once, and `ntfy`, which only gains a user. The
connection path is ssh, which is outside them.

**Read first:**

```bash
ssh homelab 'free -h; df -h /; docker network ls -q | wc -l'
```

**Gate:** using the compare's backup-API procedure, read the schema of NetAlertX's
`/data/db/app.db`, the type and timezone of the first-connection column (one value's
format only, not client data), and the own-interface MAC's presence. Correct the
constants in `netalertr_compare.py`, re-run `--self-test`, and commit. Do not trust the
compare until this is done.

### Steps

1. **Repo.** With `lifecycle: developing`:
   ```bash
   mkdir -p ~/Projects/_personal/homelab/stacks/netalertr
   cp -a ~/Projects/_personal/netalertr/deploy/stack/. ~/Projects/_personal/homelab/stacks/netalertr/
   ```
   Then, in the `homelab` repo:
   - Register volume `netalertr_data` in `stacks/backup/compose.yaml`, in both the mount
     and `external: true` lists, following `netalertx_data`.
   - Caddy: an `@netalertr` block copied from `@bitskit`, upstream `netalertr:8080`,
     no Authentik.
   - `scripts/check_vhosts.py`: add it to `NOT_PHONE_PROBED` with the reason "an agent
     API, not used from the phone".
   - `scripts/status.py`: add `netalertr_problem()`, running
     `docker exec netalertr /netalertr --healthcheck` with `DOCKER_TIMEOUT`, guarded by
     `has_run_here(state, "netalertr")`, beside the NetAlertX check. New tests go in
     `scripts/test_status.py`: healthy gives no problem, degraded reports the printed
     reason, and a failed exec reports it could not ask.
   - Run `uv run scripts/ports.py`, `uv run scripts/check_backups.py` and
     `./scripts/check.sh`. Commit, stating the Authentik exemption in the message.
   - 🛑 Push.
2. 🛑 **DNS.** Add the public A record and the Pi-hole Local DNS record, as in
   `adding-a-stack.md` §3.
3. 🛑 **Deploy.** On `sys76`, run the following. The key is the view-only one, and
   nothing echoes it. `pv` shows the image transfer.
   ```bash
   DREAM_URL=https://<dream address from devices.md>/proxy/network \
   UNIFI_API_KEY="$(cat "${XDG_DATA_HOME:-$HOME/.local/share}/_r_/netalertr/token")" \
     stacks/netalertr/netalertr-deploy.sh ~/Projects/_personal/netalertr
   ```
   Count containers with `docker ps -q | wc -l` before and after: one more.
4. **Check the baseline.** `ssh homelab 'docker exec netalertr /netalertr --healthcheck'`
   prints ok, no alert arrived, and on `homelab`:
   ```bash
   cd /opt/homelab/stacks/netalertr && ~/.local/bin/uv run netalertr_compare.py
   ```
   It must show no NetAlertX MAC missing beyond the named own-interface exception, and
   clients on all four networks. If not, stop, delete the volume after approval, and
   diagnose.
5. 🛑 **Caddy.** `cd /opt/homelab/stacks/caddy && docker compose up -d --force-recreate caddy`,
   then `docker exec caddy grep -c netalertr /etc/caddy/Caddyfile`. From `sys76`: no
   token gives 401, with the token `/health` gives 200, and `https://nosuch.<domain>`
   closes with no response.
6. 🛑 **Backup.** `cd /opt/homelab/stacks/backup && docker compose up -d --force-recreate`,
   then `ssh homelab 'cd /opt/homelab && ~/.local/bin/uv run scripts/check_backups.py'`.
7. 🛑 **Kuma.** Add the monitor, by container name over `edge`, at
   `http://netalertr:8080/health` with the bearer header. Read `stacks/uptime-kuma/README.md`
   first, and confirm how the token is stored. Then
   `ssh homelab 'cd /opt/homelab && ~/.local/bin/uv run scripts/check_monitors.py'`.
8. `ssh homelab 'cd /opt/homelab && ~/.local/bin/uv run scripts/status.py --capture && ~/.local/bin/uv run scripts/status.py'`.
   Read the table.
9. **Record.** Add a `## STATUS` block to `memory-trim-plan.md` in `homelab-private`:
   phase, seed time, next compare command. Create life-queue tasks for day 7 (force
   the new-device test if none has occurred) and day 14 (stop and report to the owner
   if not passed), searching open tasks first.

### Side-by-side run

Run the compare every few days. Perform and record each test from the spec's
"Tests during the run", with these commands where a change is needed. Each edits one
value in `stacks/netalertr/.env`, then runs `docker compose up -d`, and later restores it:

| Test | Change | Pass |
|---|---|---|
| Restart | `docker restart netalertr` | No alerts; compare unchanged |
| Bad UniFi key | `UNIFI_API_KEY=wrong` | `status.py` reports it past 30 min; nothing falsely new; recovers when restored |
| `dream` unreachable | `UNIFI_URL=https://192.0.2.1/proxy/network` | Same |
| Bad ntfy token | `NTFY_TOKEN=wrong`, during a new-device test | `alerts_stuck` after an hour; exactly one alert once restored |
| New device | 🛑 Owner joins a device with a fresh randomized MAC | Both alert; title names `netalertr`; flag shown |
| Short visit | 🛑 Same kind of device, under 5 min, between polls | Recorded either way |
| API | From an agent on `sys76` and one on `homelab` | All four paths answer |
| Memory | `docker exec` cannot read it in a scratch image, so read the cgroup's `memory.stat` on `homelab`, anonymous, as `memory-trim-plan.md` does | Recorded in `resource-savings.md` |

**A miss:** record it, fix it in a commit, redeploy, set a new day 0 in the STATUS block
and move both tasks. Before cutover, assemble the evidence: latest compare output with an
empty outbox, each test's result, and the memory figure. End conditions are in the spec.

After 3 to 7 days with no flapping, promote to
`lifecycle: production`.

### Cutover (separate approval)

1. 🛑 Owner approves, with the compare output and test records in hand.
2. Save NetAlertX's public and Pi-hole DNS records to `homelab-private`, read them back,
   and copy `stacks/netalertx/.env` on `homelab` to a mode-600 file outside the checkout,
   `~/netalertx.env.keep`.
3. One commit in the `homelab` repo, whose hash is recorded in the STATUS block: delete
   `stacks/netalertx/`; remove its Caddy block, its `check_vhosts.py` entry, its Kuma
   expectation, and its `status.py` check and tests. Ask first about removing those
   tests, per the owner's rule on changing tests. **Keep** the `netalertx_data` backup
   mount, with a comment naming the 30-day task. Volume and key are retained.
4. `cd /opt/homelab/stacks/netalertx && docker compose down`, without `-v`, **before** the
   pull that deletes the directory. Pull, recreate Caddy, remove the Kuma monitor and DNS
   records.
5. Tick item 2 in `memory-trim-plan.md`, update `devices.md` if it names NetAlertX, and
   record what was measured.
6. Create the 30-day life-queue task: remove the `netalertx_data` registration, recreate
   the backup container, run `check_backups.py`, confirm with `docker ps -a --filter
   volume=netalertx_data` that nothing uses the volume, `docker volume rm netalertx_data`,
   delete `~/netalertx.env.keep`, then confirm which key NetAlertX really uses and revoke it.

**Rollback in the 30 days:** `git revert <recorded hash>`, push, pull on `homelab`; restore
`~/netalertx.env.keep` to `stacks/netalertx/.env`; re-add DNS from the saved records and
read them back; recreate Caddy; `docker compose up -d` in `stacks/netalertx`; re-add the
Kuma monitor. Verify a successful UniFi import and a delivered alert. After revocation, a
fresh key is also needed.

## Spec coverage

| Spec requirement | Step and tests |
|---|---|
| First run | 3, 8 `first_run_*`; Part 2 step 4 |
| New MAC, known MAC | 3, 8 |
| UniFi unreachable | 8 `unifi_unreachable_*`; side-by-side |
| Odd responses | 1, 3, 6, 8 `one_endpoint_failing_changes_nothing` |
| Events, VLAN | 3 |
| Store, corrupt file, cap, prune | 2, 3 |
| Names off disk | 2 `state_file_holds_no_transient_fields` |
| Outbox, restart, repeat limit | 5, 8 |
| API and auth | 4, 7 |
| Health and `--healthcheck` | 6, 8; Part 2 step 1 |
| Key never logged or stored | 7, 8 |
| Deployment shape, backup, Kuma | 9 `deploy/smoke.sh`; Part 2 |
| Compare and end conditions | 9; side-by-side |
| Rollback | Part 2 |
