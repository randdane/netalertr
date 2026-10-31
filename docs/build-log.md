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
