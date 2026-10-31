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
