use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const DEFAULT_STATE_PATH: &str = "/data/state.json";

#[derive(Debug, Clone, Default, PartialEq)]
struct Client {
    mac: String,
    name: Option<String>,
    hostname: Option<String>,
    oui: Option<String>,
    first_seen: Option<i64>,
    last_seen: Option<i64>,
    ip: Option<String>,
    network: Option<String>,
    vlan: Option<i64>,
}

#[derive(Debug, PartialEq)]
enum PollError {
    NotJson,
    BadRc,
    Empty,
    AllBadMacs,
    Http(u16),
    Timeout,
    Network,
}

/// Lowercased MAC if it is six colon-separated hex pairs.
fn norm_mac(s: &str) -> Option<String> {
    let parts: Vec<&str> = s.split(':').collect();
    let ok = parts.len() == 6 && parts.iter().all(|p| p.len() == 2 && p.bytes().all(|b| b.is_ascii_hexdigit()));
    ok.then(|| s.to_ascii_lowercase())
}

/// Bit 0x02 of the first octet marks a locally administered (randomized) MAC.
fn is_randomized(mac: &str) -> bool {
    u8::from_str_radix(&mac[..2], 16).is_ok_and(|b| b & 0x02 != 0)
}

/// Non-empty string or None; null, absent, empty and wrong-typed all mean unknown.
fn text(v: &Value, k: &str) -> Option<String> {
    v.get(k)?.as_str().filter(|s| !s.is_empty()).map(String::from)
}

fn int(v: &Value, k: &str) -> Option<i64> {
    v.get(k)?.as_i64()
}

type Parsed = Result<(Vec<Client>, usize), PollError>;

/// `rest/user`: `last_ip` and `last_connection_network_name` become `ip` and `network`.
/// Returns the valid clients and the count of skipped records.
fn parse_list(body: &str) -> Parsed {
    parse(body, "last_ip", "last_connection_network_name")
}

/// `stat/sta`: reads only its own `ip` and `network`, never the lagging `rest/user` spellings.
fn parse_sta(body: &str) -> Parsed {
    parse(body, "ip", "network")
}

fn parse(body: &str, ip_key: &str, net_key: &str) -> Parsed {
    let v: Value = serde_json::from_str(body).map_err(|_| PollError::NotJson)?;
    if v.pointer("/meta/rc").and_then(Value::as_str) != Some("ok") {
        return Err(PollError::BadRc);
    }
    let list = v.get("data").and_then(Value::as_array).filter(|l| !l.is_empty()).ok_or(PollError::Empty)?;
    let mut clients = Vec::new();
    let mut skipped = 0;
    for r in list {
        let Some(mac) = r.get("mac").and_then(Value::as_str).and_then(norm_mac) else {
            skipped += 1;
            continue;
        };
        clients.push(Client {
            mac,
            name: text(r, "name"),
            hostname: text(r, "hostname"),
            oui: text(r, "oui"),
            first_seen: int(r, "first_seen"),
            last_seen: int(r, "last_seen"),
            ip: text(r, ip_key),
            network: text(r, net_key),
            vlan: int(r, "vlan"),
        });
    }
    if clients.is_empty() {
        return Err(PollError::AllBadMacs);
    }
    Ok((clients, skipped))
}

/// What is kept about a known MAC. Names, hostnames, `oui` and `last_seen` are
/// deliberately not here: they live in memory from the latest good poll.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct Known {
    first_recorded: i64,
    ip: Option<String>,
    network: Option<String>,
    vlan: Option<i64>,
}

impl Known {
    #[cfg(test)]
    fn from_client(c: &Client, now: i64) -> Known {
        Known { first_recorded: now, ip: c.ip.clone(), network: c.network.clone(), vlan: c.vlan }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct Event {
    at: i64,
    mac: String,
    #[serde(rename = "type")]
    kind: String,
    from: Option<String>,
    to: Option<String>,
    vlan: Option<i64>,
    /// Only on `new` events.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    alerted_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Outbox {
    mac: String,
    queued_at: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct State {
    seeded: bool,
    seeded_at: Option<i64>,
    known: BTreeMap<String, Known>,
    events: Vec<Event>,
    outbox: Vec<Outbox>,
}

struct Core {
    path: PathBuf,
    state: State,
    /// (mac, accepted_at) for alerts ntfy accepted but whose ack save failed. In memory
    /// only: a restart loses them, which is the spec's one accepted repeat.
    acks: Vec<(String, i64)>,
    health: Health,
    /// The latest good poll of this process; `None` until the first one.
    snapshot: Option<Snapshot>,
    /// Bearer token for the API. Never saved, never put in a response.
    api_token: String,
}

/// Directory holding `path`; a bare filename's parent is `Some("")`, which means ".".
fn parent_dir(path: &Path) -> &Path {
    match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    }
}

impl Core {
    fn new(path: PathBuf, state: State) -> Core {
        Core { path, state, acks: Vec::new(), health: Health::default(), snapshot: None, api_token: String::new() }
    }

    fn load(path: PathBuf) -> Result<Self, String> {
        let state = match fs::read(&path) {
            Ok(b) => serde_json::from_slice(&b)
                // Refuse to start: a blank state would silently forget every known device.
                .map_err(|e| format!("{} is corrupt: {e}", path.display()))?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => State::default(),
            Err(e) => return Err(format!("read {}: {e}", path.display())),
        };
        Ok(Core::new(path, state))
    }

    /// Writes `state`, not `self.state`, so a caller can save a clone and swap it in
    /// only on success. Write, fsync, rename, fsync the directory: a crash leaves the
    /// old file or the new one, never half of one.
    fn save(&self, state: &State) -> std::io::Result<()> {
        let tmp = self.path.with_extension("tmp");
        // Open the directory first, so a failure here cannot come after the rename.
        let dir = fs::File::open(parent_dir(&self.path))?;
        let mut f = fs::File::create(&tmp)?;
        f.write_all(&serde_json::to_vec(state)?)?;
        f.sync_all()?;
        fs::rename(&tmp, &self.path)?;
        dir.sync_all()
    }
}

/// Result of `Core::apply`: the new state (a clone; `self` is untouched) and whether
/// it differs from the old one. The caller saves `state` when `changed`, then swaps.
struct Changed {
    state: State,
    changed: bool,
}

const EVENT_MAX_AGE_SECS: i64 = 90 * 86400;
const EVENT_CAP: usize = 5000;

impl Core {
    /// Works on a clone. Changes come from `stas` only; `users` may lag, so it only
    /// supplies MACs and the starting values of a new device.
    fn apply(&self, users: &[Client], stas: &[Client], skipped: usize, now: i64) -> Changed {
        let mut st = self.state.clone();
        if !st.seeded && skipped > 0 {
            // A partial baseline would raise false alerts later: stay unseeded, touch nothing.
            return Changed { state: st, changed: false };
        }
        let mut seen: BTreeMap<&str, (Option<&Client>, Option<&Client>)> = BTreeMap::new();
        for u in users {
            seen.entry(&u.mac).or_default().0 = Some(u);
        }
        for t in stas {
            seen.entry(&t.mac).or_default().1 = Some(t);
        }
        let mut changed = false;
        if !st.seeded {
            for (mac, (u, t)) in &seen {
                st.known.insert(mac.to_string(), merged(*u, *t, now));
            }
            st.seeded = true;
            st.seeded_at = Some(now);
            return Changed { state: st, changed: true };
        }
        for (mac, (u, t)) in &seen {
            let Some(k) = st.known.get_mut(*mac) else {
                let k = merged(*u, *t, now);
                st.events.push(Event { at: now, mac: mac.to_string(), kind: "new".into(), vlan: k.vlan, ..Default::default() });
                st.outbox.push(Outbox { mac: mac.to_string(), queued_at: now });
                st.known.insert(mac.to_string(), k);
                changed = true;
                continue;
            };
            let Some(t) = t else { continue };
            let mut ev = |kind: &str, from: Option<String>, to: Option<String>, vlan: Option<i64>| {
                st.events.push(Event { at: now, mac: mac.to_string(), kind: kind.into(), from, to, vlan, alerted_at: None });
            };
            if let Some(ip) = &t.ip {
                if k.ip.as_ref() != Some(ip) {
                    if k.ip.is_some() {
                        ev("ip_changed", k.ip.clone(), Some(ip.clone()), None);
                    }
                    k.ip = Some(ip.clone());
                    changed = true;
                }
            }
            let net_differs = t.network.is_some() && k.network.is_some() && t.network != k.network;
            let vlan_differs = t.vlan.is_some() && k.vlan.is_some() && t.vlan != k.vlan;
            if net_differs || vlan_differs {
                ev("network_changed", k.network.clone(), t.network.clone().or(k.network.clone()), t.vlan);
            }
            if t.network.is_some() && t.network != k.network {
                k.network = t.network.clone();
                changed = true;
            }
            if t.vlan.is_some() && t.vlan != k.vlan {
                k.vlan = t.vlan;
                changed = true;
            }
        }
        let before = st.events.len();
        st.events.retain(|e| e.at >= now - EVENT_MAX_AGE_SECS);
        changed |= st.events.len() != before;
        // ponytail: 5,000-event cap on a JSON file. Reaching it means the change rules need
        // another look; if the log really must grow, move it to SQLite.
        if st.events.len() > EVENT_CAP {
            let over = st.events.len() - EVENT_CAP;
            st.events.drain(..over);
            changed = true;
        }
        Changed { state: st, changed }
    }
}

/// A device's stored values: `stat/sta` first, else `rest/user` (which has no VLAN).
fn merged(u: Option<&Client>, t: Option<&Client>, now: i64) -> Known {
    let pick = |f: fn(&Client) -> Option<String>| t.and_then(f).or_else(|| u.and_then(f));
    Known {
        first_recorded: now,
        ip: pick(|c| c.ip.clone()),
        network: pick(|c| c.network.clone()),
        vlan: t.and_then(|c| c.vlan), // rest/user has no VLAN
    }
}

/// The latest good poll, in memory only: both lists merged, `stat/sta` winning.
#[derive(Debug, Clone, Default)]
struct Snapshot {
    as_of: i64,
    devices: BTreeMap<String, Client>,
    /// MACs listed by `stat/sta`.
    active: BTreeSet<String>,
}

fn merge_lists(users: &[Client], stas: &[Client], as_of: i64) -> Snapshot {
    let mut devices: BTreeMap<String, Client> = users.iter().map(|u| (u.mac.clone(), u.clone())).collect();
    let mut active = BTreeSet::new();
    for t in stas {
        active.insert(t.mac.clone());
        let d = devices.entry(t.mac.clone()).or_insert_with(|| Client { mac: t.mac.clone(), ..Default::default() });
        // Every value stat/sta has replaces rest/user's; what it lacks stays.
        let t = t.clone();
        d.name = t.name.or(d.name.take());
        d.hostname = t.hostname.or(d.hostname.take());
        d.oui = t.oui.or(d.oui.take());
        d.first_seen = t.first_seen.or(d.first_seen);
        d.last_seen = t.last_seen.or(d.last_seen);
        d.ip = t.ip.or(d.ip.take());
        d.network = t.network.or(d.network.take());
        d.vlan = t.vlan.or(d.vlan);
    }
    Snapshot { as_of, devices, active }
}

/// One device as the API shows it. A MAC absent from the snapshot is `on_dream: false`
/// and shows only its stored values.
fn device_json(mac: &str, k: &Known, snap: &Snapshot) -> Value {
    let active = snap.active.contains(mac);
    // Not on dream: stored ip, network and vlan; every other value is unknown.
    let (c, on_dream) = match snap.devices.get(mac) {
        Some(c) => (c.clone(), true),
        None => (Client { ip: k.ip.clone(), network: k.network.clone(), vlan: k.vlan, ..Default::default() }, false),
    };
    serde_json::json!({
        "mac": mac,
        "name": c.name,
        "hostname": c.hostname,
        "vendor": c.oui,
        "ip": c.ip,
        "network": c.network,
        "vlan": c.vlan,
        "first_seen": c.first_seen,
        "last_seen": c.last_seen,
        "last_seen_approx": !active,
        "randomized": is_randomized(mac),
        "active": active,
        "on_dream": on_dream,
    })
}

struct Alert {
    title: String,
    body: String,
}

/// Built at send time, so names never reach the disk. Uses the latest snapshot, or the
/// stored IP and network when no poll has succeeded since the restart.
fn build_alert(mac: &str, k: &Known, snap: Option<&Snapshot>) -> Alert {
    let c = snap.and_then(|s| s.devices.get(mac)).cloned().unwrap_or_default();
    let ip = c.ip.or_else(|| k.ip.clone());
    let network = c.network.or_else(|| k.network.clone());
    let f = |v: Option<String>| v.unwrap_or_else(|| "unknown".into());
    let body = format!(
        "MAC: {mac}\nName: {}\nVendor: {}\nIP: {}\nNetwork: {}\nRandomized: {}",
        f(c.name.or(c.hostname)),
        f(c.oui),
        f(ip),
        f(network),
        if is_randomized(mac) { "yes" } else { "no" },
    );
    Alert { title: "netalertr: new device".into(), body }
}

/// Marks `mac`'s alert as delivered: drops its outbox entry and sets `alerted_at`.
fn ack(st: &mut State, mac: &str, at: i64) {
    st.outbox.retain(|o| o.mac != mac);
    if let Some(e) = st.events.iter_mut().rev().find(|e| e.kind == "new" && e.mac == mac && e.alerted_at.is_none()) {
        e.alerted_at = Some(at);
    }
}

/// What one `drain` pass did.
#[cfg(test)]
#[derive(Debug, PartialEq)]
struct Drained {
    sent: usize,
    /// The last save in this pass failed.
    store_failed: bool,
}

impl Core {
    /// Saves `changed.state` when it differs, then swaps it in. On a failed save the
    /// in-memory state stays as it was.
    fn commit(&mut self, changed: Changed) -> std::io::Result<()> {
        if !changed.changed {
            return Ok(());
        }
        let r = self.save(&changed.state);
        self.health.note_save(true, r.is_ok());
        r?;
        self.state = changed.state;
        Ok(())
    }

    /// First half of a drain, cheap enough to run under the lock: settles acks that ntfy
    /// accepted earlier but that could not be saved (sending those again would repeat an
    /// alert with no crash to excuse it), then builds every waiting alert. `Err` means the
    /// settling save failed, so nothing may be sent.
    fn begin_drain(&mut self, snap: Option<&Snapshot>) -> Result<Vec<(Outbox, Alert)>, ()> {
        if !self.acks.is_empty() {
            let mut next = self.state.clone();
            for (mac, at) in &self.acks {
                ack(&mut next, mac, *at);
            }
            let r = self.save(&next);
            self.health.note_save(true, r.is_ok());
            if r.is_err() {
                return Err(());
            }
            self.state = next;
            self.acks.clear();
        }
        Ok(self
            .state
            .outbox
            .iter()
            .map(|e| {
                let k = self.state.known.get(&e.mac).cloned().unwrap_or_default();
                (e.clone(), build_alert(&e.mac, &k, snap))
            })
            .collect())
    }

    /// Second half, after ntfy accepted `entry`: clone the *current* state (a poll may have
    /// committed since `begin_drain`), remove the entry and set `alerted_at`, save the
    /// clone, swap it in. A failed save is remembered in `acks` so it is never sent again.
    /// Returns whether the save worked.
    fn settle(&mut self, entry: &Outbox, now: i64) -> bool {
        let mut next = self.state.clone();
        ack(&mut next, &entry.mac, now);
        let r = self.save(&next);
        self.health.note_save(true, r.is_ok());
        if r.is_ok() {
            self.state = next;
        } else {
            self.acks.push((entry.mac.clone(), now));
        }
        r.is_ok()
    }

    /// The whole drain in one call, for tests; the service runs the two halves with the
    /// sends outside its lock. Stops at the first refusal or failed save.
    #[cfg(test)]
    fn drain(&mut self, snap: Option<&Snapshot>, now: i64, send: &mut dyn FnMut(&Alert) -> bool) -> Drained {
        let mut out = Drained { sent: 0, store_failed: false };
        let Ok(batch) = self.begin_drain(snap) else {
            out.store_failed = true;
            return out;
        };
        for (entry, alert) in batch {
            if !send(&alert) {
                break;
            }
            if self.settle(&entry, now) {
                out.sent += 1;
            } else {
                out.store_failed = true;
                break;
            }
        }
        out
    }
}

const STALE_SECS: i64 = 30 * 60;
const STUCK_SECS: i64 = 60 * 60;

const USER_FIELDS: [&str; 7] = ["name", "hostname", "oui", "first_seen", "last_seen", "last_ip", "network"];
const STA_FIELDS: [&str; 7] = ["name", "hostname", "oui", "last_seen", "ip", "network", "vlan"];

/// In-memory facts for `/health`. Counts and class names only, never client data.
#[derive(Debug, Default)]
struct Health {
    /// Set by `run`; the stale clock restarts with the process.
    started_at: i64,
    last_good_poll: Option<i64>,
    last_error: Option<String>,
    store_failed: bool,
    /// Highest `rest/user` count since the last healthy poll.
    high: usize,
    shrunk: bool,
    users: usize,
    stas: usize,
    skipped: usize,
    users_cov: BTreeMap<&'static str, usize>,
    stas_cov: BTreeMap<&'static str, usize>,
    schema: Vec<String>,
}

/// A fixed class name for a failed poll, so `last_error` cannot carry a secret.
fn error_class(e: &PollError) -> String {
    match e {
        PollError::NotJson => "not_json".into(),
        PollError::BadRc => "bad_rc".into(),
        PollError::Empty => "empty_list".into(),
        PollError::AllBadMacs => "all_bad_macs".into(),
        PollError::Http(c) => format!("http_{c}"),
        PollError::Timeout => "timeout".into(),
        PollError::Network => "network".into(),
    }
}

/// Whether `c` has a value for the named field; `last_ip` is `ip` read from `rest/user`.
fn has(c: &Client, f: &str) -> bool {
    match f {
        "name" => c.name.is_some(),
        "hostname" => c.hostname.is_some(),
        "oui" => c.oui.is_some(),
        "first_seen" => c.first_seen.is_some(),
        "last_seen" => c.last_seen.is_some(),
        "ip" | "last_ip" => c.ip.is_some(),
        "network" => c.network.is_some(),
        "vlan" => c.vlan.is_some(),
        _ => false,
    }
}

impl Health {
    fn record_good(&mut self, users: &[Client], stas: &[Client], skipped: usize, now: i64) {
        let n = users.len();
        // Latches: while the count stays under half of the highest, that highest is kept.
        self.shrunk = self.high > 0 && n * 2 < self.high;
        let cov = |list: &[Client], fields: [&'static str; 7]| fields.map(|f| (f, list.iter().filter(|c| has(c, f)).count()));
        self.users_cov = cov(users, USER_FIELDS).into_iter().collect();
        self.stas_cov = cov(stas, STA_FIELDS).into_iter().collect();
        self.schema = ["oui", "last_ip"]
            .iter()
            .filter(|f| n > 0 && self.users_cov[**f] == 0)
            .chain(["ip", "network"].iter().filter(|f| !stas.is_empty() && self.stas_cov[**f] == 0))
            .map(|f| format!("schema_changed:{f}"))
            .collect();
        // The baseline moves only on a poll with neither reason: a schema-degraded poll must
        // not let a shrinking list drag its own yardstick down.
        if !self.shrunk && self.schema.is_empty() {
            self.high = n;
        }
        (self.users, self.stas, self.skipped) = (n, stas.len(), skipped);
        self.last_good_poll = Some(now);
        self.last_error = None;
    }

    fn record_error(&mut self, e: &PollError) {
        self.last_error = Some(error_class(e));
    }

    /// A save was attempted; `ok` says whether it worked. Unattempted saves change nothing.
    fn note_save(&mut self, attempted: bool, ok: bool) {
        if attempted {
            self.store_failed = !ok;
        }
    }
}

impl Core {
    fn health(&self, now: i64) -> (u16, Value) {
        let h = &self.health;
        let st = &self.state;
        let since_start = now - h.started_at;
        let mut reasons: Vec<String> = vec![];
        if !st.seeded && since_start > STALE_SECS {
            reasons.push("seeding".into());
        } else if st.seeded && now - h.started_at.max(h.last_good_poll.unwrap_or(0)) > STALE_SECS {
            reasons.push("stale".into());
        }
        if h.shrunk {
            reasons.push("list_shrunk".into());
        }
        reasons.extend(h.schema.iter().cloned());
        let oldest = st.outbox.iter().map(|o| now - o.queued_at).max();
        if oldest.is_some_and(|a| a > STUCK_SECS) {
            reasons.push("alerts_stuck".into());
        }
        if h.store_failed {
            reasons.push("store_failed".into());
        }
        // Reported, but not an outage.
        let capped = st.events.len() >= EVENT_CAP;
        let degraded = !reasons.is_empty();
        if capped {
            reasons.push("events_capped".into());
        }
        let body = serde_json::json!({
            "status": if degraded { "degraded" } else { "ok" },
            "reasons": reasons,
            "last_good_poll": h.last_good_poll,
            "last_error": h.last_error,
            "counts": {
                "known_macs": st.known.len(),
                "rest_user_clients": h.users,
                "stat_sta_clients": h.stas,
                "skipped_records": h.skipped,
                "coverage": { "rest_user": h.users_cov, "stat_sta": h.stas_cov },
                "outbox_size": st.outbox.len(),
                "outbox_oldest_age_secs": oldest,
                "events_kept": st.events.len(),
            },
        });
        (if degraded { 503 } else { 200 }, body)
    }
}

type Response = (u16, &'static str, String);

const JSON: &str = "application/json";
const TEXT: &str = "text/plain; charset=utf-8";

/// Compares over the longer input and folds the length difference in, so a mismatch
/// never exits early. Only the token's length can show, never its bytes.
fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    let mut diff = a.len() ^ b.len();
    for i in 0..a.len().max(b.len()) {
        diff |= (a.get(i).copied().unwrap_or(0) ^ b.get(i).copied().unwrap_or(0)) as usize;
    }
    diff == 0
}

const ROOT_TEXT: &str = "netalertr: read-only API for new-device alerts and the device list.\n\
Every path except / needs the header Authorization: Bearer <token>. Only GET is accepted.\n\
\n\
GET /                      this text\n\
GET /devices               all known devices, with as_of (503 until the first good poll)\n\
GET /devices/{mac}         one device\n\
GET /events?since=<epoch>  events at or after since, oldest first\n\
GET /health                service health\n";

fn reply(code: u16, v: Value) -> Response {
    (code, JSON, v.to_string())
}

/// Error bodies are fixed strings: nothing from the request is echoed back.
fn err(code: u16, what: &'static str) -> Response {
    reply(code, serde_json::json!({ "error": what }))
}

fn event_json(e: &Event) -> Value {
    let mut v = serde_json::json!({
        "at": e.at, "mac": e.mac, "type": e.kind, "from": e.from, "to": e.to, "vlan": e.vlan,
    });
    if e.kind == "new" {
        v["alerted_at"] = e.alerted_at.into();
    }
    v
}

/// `method` and `url` as the HTTP server gives them; `auth` is the raw `Authorization`
/// header. Order: `/` first (GET only, no token); every other path checks the token
/// before the method, so an unauthenticated caller learns only 401; then 405, then routing.
fn route(method: &str, url: &str, auth: Option<&str>, core: &Core, now: i64) -> Response {
    let (path, query) = url.split_once('?').unwrap_or((url, ""));
    if path == "/" {
        return if method == "GET" { (200, TEXT, ROOT_TEXT.into()) } else { err(405, "method_not_allowed") };
    }
    let token = auth.and_then(|a| a.get(..7).filter(|p| p.eq_ignore_ascii_case("Bearer ")).map(|_| &a[7..]));
    if core.api_token.is_empty() || !token.is_some_and(|t| ct_eq(t.as_bytes(), core.api_token.as_bytes())) {
        return err(401, "unauthorized");
    }
    if method != "GET" {
        return err(405, "method_not_allowed");
    }
    match path {
        "/health" => {
            let (code, v) = core.health(now);
            reply(code, v)
        }
        "/devices" => match &core.snapshot {
            None => err(503, "no_poll_yet"),
            Some(snap) => {
                let devices: Vec<Value> = core.state.known.iter().map(|(m, k)| device_json(m, k, snap)).collect();
                reply(200, serde_json::json!({ "as_of": snap.as_of, "devices": devices }))
            }
        },
        "/events" => {
            let since = match query.split('&').find_map(|kv| kv.strip_prefix("since=")) {
                None => 0,
                Some(v) if !v.is_empty() && v.bytes().all(|b| b.is_ascii_digit()) => match v.parse::<i64>() {
                    Ok(n) => n,
                    Err(_) => return err(400, "bad_since"),
                },
                Some(_) => return err(400, "bad_since"),
            };
            let mut evs: Vec<&Event> = core.state.events.iter().filter(|e| e.at >= since).collect();
            evs.sort_by_key(|e| e.at); // stable: ties keep log order
            reply(200, serde_json::json!({ "events": evs.into_iter().map(event_json).collect::<Vec<_>>() }))
        }
        _ => match path.strip_prefix("/devices/") {
            None => err(404, "not_found"),
            Some(m) => {
                let Some(mac) = norm_mac(m) else { return err(400, "bad_mac") };
                let Some(snap) = &core.snapshot else { return err(503, "no_poll_yet") };
                match core.state.known.get(&mac) {
                    Some(k) => reply(200, device_json(&mac, k, snap)),
                    None => err(404, "unknown_mac"),
                }
            }
        },
    }
}

// ---- the service ----

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, SignatureScheme, crypto};

/// Accepts any certificate from `dream`, which presents its own. Used on the `dream` agent
/// only; the ntfy agent is a plain one.
#[derive(Debug)]
struct NoVerify(Arc<crypto::CryptoProvider>);

impl ServerCertVerifier for NoVerify {
    fn verify_server_cert(&self, _: &CertificateDer, _: &[CertificateDer], _: &ServerName, _: &[u8], _: UnixTime) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(&self, m: &[u8], c: &CertificateDer, d: &DigitallySignedStruct) -> Result<HandshakeSignatureValid, rustls::Error> {
        crypto::verify_tls12_signature(m, c, d, &self.0.signature_verification_algorithms)
    }
    fn verify_tls13_signature(&self, m: &[u8], c: &CertificateDer, d: &DigitallySignedStruct) -> Result<HandshakeSignatureValid, rustls::Error> {
        crypto::verify_tls13_signature(m, c, d, &self.0.signature_verification_algorithms)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

struct Config {
    unifi_url: String,
    unifi_key: String,
    ntfy_url: String,
    ntfy_topic: String,
    ntfy_token: String,
    poll_secs: u64,
    drain_secs: u64,
}

fn env(name: &str) -> Result<String, String> {
    std::env::var(name).map_err(|_| format!("{name} is not set"))
}

fn env_secs(name: &str, default: u64) -> Result<u64, String> {
    match std::env::var(name) {
        Err(_) => Ok(default),
        Ok(v) => v.parse().ok().filter(|n| *n > 0).ok_or(format!("{name} must be a positive number")),
    }
}

fn now() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs() as i64).unwrap_or(0)
}

fn is_timeout(t: &ureq::Transport) -> bool {
    let mut e: Option<&(dyn std::error::Error + 'static)> = std::error::Error::source(t);
    while let Some(err) = e {
        if let Some(io) = err.downcast_ref::<std::io::Error>() {
            if matches!(io.kind(), std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock) {
                return true;
            }
        }
        e = err.source();
    }
    false
}

fn classify(e: ureq::Error) -> PollError {
    match e {
        ureq::Error::Status(code, _) => PollError::Http(code),
        ureq::Error::Transport(t) if is_timeout(&t) => PollError::Timeout,
        ureq::Error::Transport(_) => PollError::Network,
    }
}

fn fetch(cfg: &Config, agent: &ureq::Agent, path: &str, parse: fn(&str) -> Parsed) -> Parsed {
    let resp = agent
        .get(&format!("{}{path}", cfg.unifi_url))
        .set("X-API-KEY", &cfg.unifi_key)
        .call()
        .map_err(classify)?;
    // Redirects are not followed (ureq would forward X-API-KEY), so a 3xx arrives as Ok.
    if !(200..=299).contains(&resp.status()) {
        return Err(PollError::Http(resp.status()));
    }
    let body = resp.into_string().map_err(|e| match e.kind() {
        std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock => PollError::Timeout,
        _ => PollError::Network,
    })?;
    parse(&body)
}

/// One poll. The fetches run with no lock held; the lock is taken only to apply and save.
/// A failed poll records its class and changes nothing else.
fn poll(cfg: &Config, agent: &ureq::Agent, core: &Mutex<Core>, wake: &Sender<()>) {
    let fetched = fetch(cfg, agent, "/api/s/default/rest/user", parse_list)
        .and_then(|u| fetch(cfg, agent, "/api/s/default/stat/sta", parse_sta).map(|s| (u, s)));
    let ((users, su), (stas, ss)) = match fetched {
        Ok(v) => v,
        Err(e) => {
            core.lock().unwrap().health.record_error(&e);
            return eprintln!("poll failed: {}", error_class(&e));
        }
    };
    let t = now();
    let mut c = core.lock().unwrap();
    let r = c.apply(&users, &stas, su + ss, t);
    if c.commit(r).is_err() {
        eprintln!("save state failed");
    }
    c.snapshot = Some(merge_lists(&users, &stas, t));
    c.health.record_good(&users, &stas, su + ss, t);
    if !c.state.outbox.is_empty() {
        let _ = wake.send(());
    }
}

/// A short, fixed description of why ntfy did not take the message.
fn publish(cfg: &Config, agent: &ureq::Agent, a: &Alert) -> Result<(), String> {
    agent
        .post(&format!("{}/", cfg.ntfy_url))
        .set("Authorization", &format!("Bearer {}", cfg.ntfy_token))
        // The text goes in the body: a name with non-ASCII characters cannot go in a header.
        .send_json(serde_json::json!({
            "topic": cfg.ntfy_topic, "title": a.title, "message": a.body, "priority": 4,
        }))
        .map_err(|e| match e {
            ureq::Error::Status(code, _) => format!("http_{code}"),
            ureq::Error::Transport(t) if is_timeout(&t) => "timeout".into(),
            ureq::Error::Transport(_) => "network".into(),
        })
        // Redirects are off, so a 3xx comes back as Ok: only a 2xx means ntfy took it.
        .and_then(|r| if (200..=299).contains(&r.status()) { Ok(()) } else { Err(format!("http_{}", r.status())) })
}

/// Two short locked steps around the network sends: `begin_drain` under the lock, every send
/// with no lock held, then `settle` under the lock again. The lock is also what keeps a
/// poll's commit and a drain's ack from overwriting each other: each works on the current
/// state, never on a copy taken before the other ran.
fn drain(cfg: &Config, agent: &ureq::Agent, core: &Mutex<Core>) {
    let batch = {
        let mut c = core.lock().unwrap();
        let snap = c.snapshot.clone();
        c.begin_drain(snap.as_ref())
    };
    let Ok(batch) = batch else {
        return eprintln!("save state failed");
    };
    for (entry, alert) in batch {
        if let Err(class) = publish(cfg, agent, &alert) {
            return eprintln!("ntfy send failed: {class}");
        }
        if !core.lock().unwrap().settle(&entry, now()) {
            return eprintln!("save state failed");
        }
    }
}

fn serve(port: &str, core: Arc<Mutex<Core>>) -> Result<(), String> {
    let server = tiny_http::Server::http(format!("0.0.0.0:{port}")).map_err(|e| e.to_string())?;
    for req in server.incoming_requests() {
        let auth = req.headers().iter().find(|h| h.field.equiv("Authorization")).map(|h| h.value.to_string());
        let (code, ct, body) = route(req.method().as_str(), req.url(), auth.as_deref(), &core.lock().unwrap(), now());
        let mut resp = tiny_http::Response::from_string(body).with_status_code(code);
        if let Ok(h) = tiny_http::Header::from_bytes(&b"Content-Type"[..], ct.as_bytes()) {
            resp.add_header(h);
        }
        let _ = req.respond(resp);
    }
    Ok(())
}

/// Asks the local service and prints one line. Exit code 0 only for a 200.
fn healthcheck() -> i32 {
    let port = std::env::var("PORT").unwrap_or_else(|_| "8080".into());
    let token = std::env::var("API_TOKEN").unwrap_or_default();
    let reasons = |r: ureq::Response| -> String {
        let v: Value = r.into_json().unwrap_or_default();
        let list: Vec<&str> = v["reasons"].as_array().map(|a| a.iter().filter_map(Value::as_str).collect()).unwrap_or_default();
        list.join(",")
    };
    let asked = ureq::get(&format!("http://127.0.0.1:{port}/health"))
        .set("Authorization", &format!("Bearer {token}"))
        .timeout(Duration::from_secs(2))
        .call();
    match asked {
        Ok(r) => {
            let why = reasons(r);
            println!("{}", if why.is_empty() { "ok".into() } else { format!("ok: {why}") });
            0
        }
        Err(ureq::Error::Status(503, r)) => {
            println!("degraded: {}", reasons(r));
            1
        }
        Err(ureq::Error::Status(code, _)) => {
            println!("could not ask: http_{code}");
            1
        }
        Err(_) => {
            println!("could not ask: no answer");
            1
        }
    }
}

fn run() -> Result<(), String> {
    let port = std::env::var("PORT").unwrap_or_else(|_| "8080".into());
    let cfg = Arc::new(Config {
        unifi_url: env("UNIFI_URL")?.trim_end_matches('/').to_string(),
        unifi_key: env("UNIFI_API_KEY")?,
        ntfy_url: env("NTFY_URL")?.trim_end_matches('/').to_string(),
        ntfy_topic: env("NTFY_TOPIC")?,
        ntfy_token: env("NTFY_TOKEN")?,
        poll_secs: env_secs("POLL_SECS", 300)?,
        drain_secs: env_secs("DRAIN_SECS", 60)?,
    });
    let api_token = env("API_TOKEN")?;
    let http_timeout = Duration::from_secs(env_secs("HTTP_TIMEOUT_SECS", 15)?);
    let path = PathBuf::from(std::env::var("STATE_PATH").unwrap_or_else(|_| DEFAULT_STATE_PATH.into()));
    let mut c = Core::load(path)?;
    c.api_token = api_token;
    c.health.started_at = now();
    let core = Arc::new(Mutex::new(c));

    // Verification is off for `dream` only (it presents its own certificate); ntfy gets a plain agent.
    let provider = Arc::new(crypto::ring::default_provider());
    let tls = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|e| e.to_string())?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(NoVerify(provider)))
        .with_no_client_auth();
    let dream = ureq::AgentBuilder::new().tls_config(Arc::new(tls)).timeout(http_timeout).redirects(0).build();
    let ntfy = ureq::AgentBuilder::new().timeout(Duration::from_secs(15)).redirects(0).build();

    let (wake, woken): (Sender<()>, Receiver<()>) = std::sync::mpsc::channel();
    // Polls at start, then every POLL_SECS.
    let (c, s) = (core.clone(), cfg.clone());
    std::thread::spawn(move || loop {
        poll(&s, &dream, &c, &wake);
        std::thread::sleep(Duration::from_secs(s.poll_secs));
    });
    // Drains at once (so waiting alerts go out without `dream`), then on a timer or a wake.
    let (c, s) = (core.clone(), cfg.clone());
    std::thread::spawn(move || loop {
        drain(&s, &ntfy, &c);
        let _ = woken.recv_timeout(Duration::from_secs(s.drain_secs));
    });
    eprintln!("netalertr listening on port {port}");
    serve(&port, core)
}

fn main() {
    if std::env::args().any(|a| a == "--healthcheck") {
        std::process::exit(healthcheck());
    }
    if let Err(e) = run() {
        eprintln!("{e}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn body(data: &str) -> String {
        format!(r#"{{"meta":{{"rc":"ok"}},"data":{data}}}"#)
    }

    #[test]
    fn empty_null_and_absent_fields_are_unknown() {
        let b = body(r#"[{"mac":"02:00:00:00:00:01","name":"","hostname":null,"oui":"","last_ip":"","first_seen":null}]"#);
        let (c, skipped) = parse_list(&b).unwrap();
        assert_eq!(skipped, 0);
        assert_eq!(c, vec![Client { mac: "02:00:00:00:00:01".into(), ..Default::default() }]);
    }

    #[test]
    fn unknown_fields_are_ignored() {
        let b = body(r#"[{"mac":"02:00:00:00:00:01","name":"test-device","oui":"Acme","last_ip":"192.0.2.5",
            "last_connection_network_name":"lan","first_seen":100,"last_seen":200,"ip":"192.0.2.9","network":"iot","vlan":107,
            "surprise":{"a":[1,2]},"another":true}]"#);
        let (c, _) = parse_list(&b).unwrap();
        let c = &c[0];
        assert_eq!(c.name.as_deref(), Some("test-device"));
        assert_eq!(c.oui.as_deref(), Some("Acme"));
        assert_eq!((c.first_seen, c.last_seen, c.vlan), (Some(100), Some(200), Some(107)));
        // parse_list reads rest/user's spellings; the stat/sta ones above are just unknown fields here
        assert_eq!(c.ip.as_deref(), Some("192.0.2.5"));
        assert_eq!(c.network.as_deref(), Some("lan"));
    }

    #[test]
    fn stat_sta_ignores_rest_user_spellings() {
        let b = body(r#"[{"mac":"02:00:00:00:00:01","last_ip":"192.0.2.5","last_connection_network_name":"lan"},
            {"mac":"02:00:00:00:00:02","last_ip":"192.0.2.5","ip":"192.0.2.9","last_connection_network_name":"lan","network":"iot","vlan":107}]"#);
        let (c, _) = parse_sta(&b).unwrap();
        assert_eq!((c[0].ip.as_deref(), c[0].network.as_deref()), (None, None));
        assert_eq!((c[1].ip.as_deref(), c[1].network.as_deref(), c[1].vlan), (Some("192.0.2.9"), Some("iot"), Some(107)));
    }

    #[test]
    fn rest_user_spellings_map_to_ip_and_network() {
        let b = body(r#"[{"mac":"02:00:00:00:00:01","last_ip":"192.0.2.5","last_connection_network_name":"lan"}]"#);
        let (c, _) = parse_list(&b).unwrap();
        assert_eq!(c[0].ip.as_deref(), Some("192.0.2.5"));
        assert_eq!(c[0].network.as_deref(), Some("lan"));
    }

    /// An invented MAC `<octet>:00:00:00:00:01`, built at runtime for tests that need a
    /// first octet other than 02 (for the randomized bit).
    fn mac_with_first_octet(octet: u8) -> String {
        format!("{octet:02x}:00:00:00:00:01")
    }

    #[test]
    fn mac_is_lowercased() {
        let b = body(r#"[{"mac":"02:00:00:00:00:AB"}]"#);
        assert_eq!(parse_list(&b).unwrap().0[0].mac, "02:00:00:00:00:ab");
        assert_eq!(norm_mac("02:00:00:00:00:AB").as_deref(), Some("02:00:00:00:00:ab"));
    }

    #[test]
    fn bad_mac_is_skipped_and_counted() {
        let b = body(r#"[{"mac":"02:00:00:00:00:01"},{"mac":"nope"},{"name":"no-mac"},{"mac":null},
            {"mac":"02:00:00:00:00"},{"mac":"02-00-00-00-00-02"},{"mac":"zz:00:00:00:00:03"},42]"#);
        let (c, skipped) = parse_list(&b).unwrap();
        assert_eq!(c.len(), 1);
        assert_eq!(skipped, 7);
    }

    #[test]
    fn randomized_bit_is_read_from_first_octet() {
        assert!(is_randomized("02:00:00:00:00:01"));
        assert!(is_randomized(&mac_with_first_octet(0xfe)));
        assert!(!is_randomized(&mac_with_first_octet(0x00)));
        assert!(!is_randomized(&mac_with_first_octet(0x04)));
    }

    #[test]
    fn meta_rc_not_ok_fails() {
        assert_eq!(parse_list(r#"{"meta":{"rc":"error"},"data":[{"mac":"02:00:00:00:00:01"}]}"#), Err(PollError::BadRc));
        assert_eq!(parse_list(r#"{"data":[{"mac":"02:00:00:00:00:01"}]}"#), Err(PollError::BadRc));
    }

    #[test]
    fn non_json_fails() {
        assert_eq!(parse_list("<html>nope</html>"), Err(PollError::NotJson));
        assert_eq!(parse_list(""), Err(PollError::NotJson));
    }

    #[test]
    fn empty_list_fails() {
        assert_eq!(parse_list(&body("[]")), Err(PollError::Empty));
        assert_eq!(parse_list(r#"{"meta":{"rc":"ok"}}"#), Err(PollError::Empty));
    }

    #[test]
    fn all_bad_macs_fails() {
        assert_eq!(parse_list(&body(r#"[{"mac":"x"},{"name":"y"}]"#)), Err(PollError::AllBadMacs));
    }

    fn scratch(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("netalertr-{}-{name}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        fs::create_dir_all(&d).unwrap();
        d.join("state.json")
    }

    #[test]
    fn missing_file_starts_unseeded() {
        let c = Core::load(scratch("missing")).unwrap();
        assert_eq!(c.state, State::default());
        assert!(!c.state.seeded);
    }

    #[test]
    fn corrupt_file_refuses_to_start() {
        let p = scratch("corrupt");
        fs::write(&p, b"{not json").unwrap();
        let e = Core::load(p.clone()).err().expect("must refuse");
        assert!(e.contains("corrupt"), "{e}");
        assert_eq!(fs::read(&p).unwrap(), b"{not json", "file left untouched");
    }

    #[test]
    fn save_then_load_round_trips() {
        let p = scratch("roundtrip");
        let mut st = State { seeded: true, seeded_at: Some(1000), ..Default::default() };
        st.known.insert("02:00:00:00:00:01".into(), Known {
            first_recorded: 1000, ip: Some("192.0.2.5".into()), network: Some("lan".into()), vlan: Some(107),
        });
        st.known.insert("02:00:00:00:00:02".into(), Known::default());
        st.events.push(Event {
            at: 1100, mac: "02:00:00:00:00:01".into(), kind: "new".into(), alerted_at: Some(1105), ..Default::default()
        });
        st.events.push(Event {
            at: 1200, mac: "02:00:00:00:00:01".into(), kind: "ip_changed".into(),
            from: Some("192.0.2.5".into()), to: Some("192.0.2.6".into()), ..Default::default()
        });
        st.outbox.push(Outbox { mac: "02:00:00:00:00:02".into(), queued_at: 1300 });
        let core = Core::new(p.clone(), State::default());
        core.save(&st).unwrap();
        assert_eq!(Core::load(p.clone()).unwrap().state, st);
        assert!(!p.with_extension("tmp").exists(), "temp file renamed away");
    }

    #[test]
    fn state_file_holds_no_transient_fields() {
        let b = r#"{"meta":{"rc":"ok"},"data":[{"mac":"02:00:00:00:00:01","name":"MARK-NAME-1","hostname":"MARK-HOST-2",
            "oui":"MARK-OUI-3","last_seen":987654321,"first_seen":100,"last_ip":"192.0.2.5",
            "last_connection_network_name":"lan"}]}"#;
        let (clients, _) = parse_list(b).unwrap();
        let mut st = State { seeded: true, seeded_at: Some(1000), ..Default::default() };
        for c in &clients {
            st.known.insert(c.mac.clone(), Known::from_client(c, 1000));
        }
        st.outbox.push(Outbox { mac: clients[0].mac.clone(), queued_at: 1000 });
        let p = scratch("transient");
        Core::new(p.clone(), State::default()).save(&st).unwrap();
        let bytes = String::from_utf8(fs::read(&p).unwrap()).unwrap();
        for m in ["MARK-NAME-1", "MARK-HOST-2", "MARK-OUI-3", "987654321"] {
            assert!(!bytes.contains(m), "{m} leaked into the state file");
        }
        assert!(bytes.contains("192.0.2.5"), "sanity: stored values are present");
    }

    fn cl(mac: &str, ip: Option<&str>, net: Option<&str>, vlan: Option<i64>) -> Client {
        Client {
            mac: mac.into(),
            ip: ip.map(Into::into),
            network: net.map(Into::into),
            vlan,
            ..Default::default()
        }
    }

    const A: &str = "02:00:00:00:00:0a";
    const B: &str = "02:00:00:00:00:0b";
    const C: &str = "02:00:00:00:00:0c";
    const NOW: i64 = 10_000_000;

    fn known(ip: Option<&str>, net: Option<&str>, vlan: Option<i64>) -> Known {
        Known { first_recorded: 1000, ip: ip.map(Into::into), network: net.map(Into::into), vlan }
    }

    /// A seeded core that already knows A (and B, if `with_b`).
    fn seeded(with_b: bool) -> Core {
        let mut st = State { seeded: true, seeded_at: Some(1000), ..Default::default() };
        st.known.insert(A.into(), known(Some("192.0.2.1"), Some("lan"), Some(1)));
        if with_b {
            st.known.insert(B.into(), known(Some("192.0.2.2"), Some("lan"), None));
        }
        Core::new(PathBuf::from("/nonexistent/state.json"), st)
    }

    fn sta_a(ip: Option<&str>, net: Option<&str>, vlan: Option<i64>) -> Vec<Client> {
        vec![cl(A, ip, net, vlan)]
    }

    #[test]
    fn first_run_records_everyone_without_alerting() {
        let core = Core::new(PathBuf::new(), State::default());
        let r = core.apply(&[cl(A, Some("192.0.2.1"), Some("lan"), None), cl(B, None, None, None)], &[], 0, NOW);
        assert!(r.changed && r.state.seeded);
        assert_eq!(r.state.seeded_at, Some(NOW));
        assert_eq!(r.state.known.len(), 2);
        assert_eq!(r.state.known[A].ip.as_deref(), Some("192.0.2.1"));
        assert_eq!(r.state.known[A].first_recorded, NOW);
        assert!(r.state.events.is_empty() && r.state.outbox.is_empty());
    }

    #[test]
    fn first_run_includes_macs_only_in_stat_sta() {
        let core = Core::new(PathBuf::new(), State::default());
        let r = core.apply(&[cl(A, None, None, None)], &[cl(C, Some("192.0.2.3"), Some("iot"), Some(107))], 0, NOW);
        assert_eq!(r.state.known.len(), 2);
        assert_eq!(r.state.known[C], Known { first_recorded: NOW, ip: Some("192.0.2.3".into()), network: Some("iot".into()), vlan: Some(107) });
        assert!(r.state.events.is_empty() && r.state.outbox.is_empty());
    }

    #[test]
    fn first_run_with_skipped_records_does_not_seed() {
        let core = Core::new(PathBuf::new(), State::default());
        let r = core.apply(&[cl(A, None, None, None)], &[cl(B, None, None, None)], 1, NOW);
        assert!(!r.changed);
        assert_eq!(r.state, State::default());
    }

    #[test]
    fn new_mac_writes_event_and_outbox() {
        let core = seeded(false);
        let r = core.apply(&[cl(A, Some("192.0.2.1"), Some("lan"), None), cl(B, Some("192.0.2.2"), Some("lan"), None)], &[], 0, NOW);
        assert!(r.changed);
        assert_eq!(r.state.events.len(), 1);
        let e = &r.state.events[0];
        assert_eq!((e.at, e.mac.as_str(), e.kind.as_str(), e.alerted_at), (NOW, B, "new", None));
        assert_eq!(r.state.outbox, vec![Outbox { mac: B.into(), queued_at: NOW }]);
        assert_eq!(r.state.known[B].ip.as_deref(), Some("192.0.2.2"));
        assert_eq!(r.state.known[B].first_recorded, NOW);
        assert_eq!(core.state.known.len(), 1, "self is untouched");
    }

    #[test]
    fn new_mac_only_in_stat_sta_is_new() {
        let core = seeded(false);
        let r = core.apply(&[cl(A, None, None, None)], &[cl(C, Some("192.0.2.3"), Some("iot"), Some(107))], 0, NOW);
        assert_eq!(r.state.events.len(), 1);
        assert_eq!((r.state.events[0].mac.as_str(), r.state.events[0].kind.as_str()), (C, "new"));
        assert_eq!(r.state.events[0].vlan, Some(107));
        assert_eq!(r.state.outbox.len(), 1);
        assert_eq!(r.state.known[C].vlan, Some(107));
    }

    #[test]
    fn known_mac_writes_nothing() {
        let core = seeded(false);
        let r = core.apply(&[cl(A, Some("192.0.2.1"), Some("lan"), None)], &sta_a(Some("192.0.2.1"), Some("lan"), Some(1)), 0, NOW);
        assert!(!r.changed);
        assert_eq!(r.state, core.state);
    }

    #[test]
    fn known_mac_missing_from_lists_is_kept_and_not_new() {
        let core = seeded(true);
        let r = core.apply(&[cl(A, Some("192.0.2.1"), Some("lan"), None)], &[], 0, NOW);
        assert!(r.state.known.contains_key(B));
        assert!(r.state.events.is_empty() && r.state.outbox.is_empty());
        assert!(!r.changed);
    }

    #[test]
    fn shortened_list_makes_nothing_new() {
        let mut core = seeded(true);
        core.state.known.insert(C.into(), known(None, None, None));
        let full = core.apply(&[cl(A, None, None, None), cl(B, None, None, None), cl(C, None, None, None)], &[], 0, NOW);
        assert!(full.state.events.is_empty());
        let short = core.apply(&[cl(C, None, None, None)], &[], 0, NOW);
        assert!(short.state.events.is_empty() && short.state.outbox.is_empty());
        assert_eq!(short.state.known.len(), 3);
        // and A returning after a short list is still not new
        let back = Core::new(PathBuf::new(), short.state).apply(&[cl(A, None, None, None)], &[], 0, NOW + 300);
        assert!(back.state.events.is_empty() && back.state.outbox.is_empty());
    }

    #[test]
    fn ip_change_from_stat_sta_is_logged_without_alert() {
        let core = seeded(false);
        let r = core.apply(&[], &sta_a(Some("192.0.2.77"), Some("lan"), Some(1)), 0, NOW);
        assert!(r.changed);
        assert_eq!(r.state.events.len(), 1);
        let e = &r.state.events[0];
        assert_eq!((e.kind.as_str(), e.mac.as_str(), e.at), ("ip_changed", A, NOW));
        assert_eq!((e.from.as_deref(), e.to.as_deref()), (Some("192.0.2.1"), Some("192.0.2.77")));
        assert!(r.state.outbox.is_empty());
        assert_eq!(r.state.known[A].ip.as_deref(), Some("192.0.2.77"));
    }

    #[test]
    fn network_change_is_logged_without_alert() {
        let core = seeded(false);
        let r = core.apply(&[], &sta_a(Some("192.0.2.1"), Some("iot"), Some(107)), 0, NOW);
        assert_eq!(r.state.events.len(), 1);
        let e = &r.state.events[0];
        assert_eq!(e.kind, "network_changed");
        assert_eq!((e.from.as_deref(), e.to.as_deref(), e.vlan), (Some("lan"), Some("iot"), Some(107)));
        assert!(r.state.outbox.is_empty());
        assert_eq!(r.state.known[A].network.as_deref(), Some("iot"));
        assert_eq!(r.state.known[A].vlan, Some(107));
    }

    #[test]
    fn vlan_change_same_network_is_network_changed() {
        let core = seeded(false);
        let r = core.apply(&[], &sta_a(Some("192.0.2.1"), Some("lan"), Some(5)), 0, NOW);
        assert_eq!(r.state.events.len(), 1, "one event, not two");
        let e = &r.state.events[0];
        assert_eq!(e.kind, "network_changed");
        assert_eq!((e.from.as_deref(), e.to.as_deref(), e.vlan), (Some("lan"), Some("lan"), Some(5)));
        assert_eq!(r.state.known[A].vlan, Some(5));
    }

    #[test]
    fn rest_user_difference_is_not_a_change() {
        let core = seeded(false);
        let r = core.apply(&[cl(A, Some("192.0.2.99"), Some("other"), Some(9))], &[], 0, NOW);
        assert!(!r.changed);
        assert_eq!(r.state, core.state);
        // even when stat/sta lists the client without values of its own
        let r = core.apply(&[cl(A, Some("192.0.2.99"), Some("other"), Some(9))], &sta_a(None, None, None), 0, NOW);
        assert!(!r.changed);
    }

    #[test]
    fn missing_value_is_not_a_change() {
        let core = seeded(false);
        let r = core.apply(&[], &sta_a(None, None, None), 0, NOW);
        assert!(!r.changed);
        assert_eq!(r.state.known[A], core.state.known[A]);
    }

    #[test]
    fn alias_and_hostname_change_is_not_an_event() {
        let core = seeded(false);
        let renamed = |mut c: Client| {
            c.name = Some("renamed-device".into());
            c.hostname = Some("renamed-host".into());
            c
        };
        let user = renamed(cl(A, Some("192.0.2.1"), Some("lan"), None));
        let sta = renamed(cl(A, Some("192.0.2.1"), Some("lan"), Some(1)));
        let r = core.apply(&[user], &[sta], 0, NOW);
        assert!(!r.changed);
        assert!(r.state.events.is_empty() && r.state.outbox.is_empty());
        assert_eq!(r.state, core.state);
    }

    #[test]
    fn first_real_value_fills_without_event() {
        let mut core = seeded(false);
        core.state.known.insert(A.into(), known(None, None, None));
        let r = core.apply(&[], &sta_a(Some("192.0.2.1"), Some("lan"), Some(1)), 0, NOW);
        assert!(r.changed, "a filled value must be saved");
        assert!(r.state.events.is_empty() && r.state.outbox.is_empty());
        assert_eq!(r.state.known[A], known(Some("192.0.2.1"), Some("lan"), Some(1)));
    }

    #[test]
    fn unchanged_poll_needs_no_save() {
        let mut core = seeded(true);
        core.state.events.push(Event { at: NOW - 86400, mac: A.into(), kind: "ip_changed".into(), ..Default::default() });
        let r = core.apply(
            &[cl(A, Some("192.0.2.1"), Some("lan"), None), cl(B, Some("192.0.2.2"), Some("lan"), None)],
            &sta_a(Some("192.0.2.1"), Some("lan"), Some(1)),
            0,
            NOW,
        );
        assert!(!r.changed);
        assert_eq!(r.state, core.state);
    }

    #[test]
    fn events_over_90_days_are_pruned() {
        let mut core = seeded(false);
        let day = 86400;
        for (age, mac) in [(91 * day, B), (90 * day, C), (89 * day, A)] {
            core.state.events.push(Event { at: NOW - age, mac: mac.into(), kind: "ip_changed".into(), ..Default::default() });
        }
        let r = core.apply(&[], &sta_a(Some("192.0.2.1"), Some("lan"), Some(1)), 0, NOW);
        assert!(r.changed, "pruning alone must trigger a save");
        let macs: Vec<&str> = r.state.events.iter().map(|e| e.mac.as_str()).collect();
        assert_eq!(macs, vec![C, A], "only events older than 90 days go");
    }

    #[test]
    fn event_cap_drops_oldest_at_5000() {
        let mut core = seeded(false);
        for i in 0..5000 {
            core.state.events.push(Event { at: NOW - 5000 + i, mac: A.into(), kind: "ip_changed".into(), ..Default::default() });
        }
        let r = core.apply(&[cl(C, None, None, None)], &[], 0, NOW);
        assert_eq!(r.state.events.len(), 5000);
        assert_eq!(r.state.events[0].at, NOW - 4999, "oldest dropped");
        assert_eq!((r.state.events[4999].kind.as_str(), r.state.events[4999].mac.as_str()), ("new", C));
    }

    #[test]
    fn save_to_bare_filename_succeeds() {
        // Not a real save: that would drop a file in the cwd shared by every test.
        assert_eq!(parent_dir(Path::new("state.json")), Path::new("."));
        assert_eq!(parent_dir(Path::new("/data/state.json")), Path::new("/data"));
        fs::File::open(parent_dir(Path::new("state.json"))).expect("the directory must be openable");
    }

    #[test]
    fn network_change_without_vlan_has_null_event_vlan() {
        let core = seeded(false); // stored vlan is Some(1)
        let r = core.apply(&[], &sta_a(Some("192.0.2.1"), Some("iot"), None), 0, NOW);
        assert_eq!(r.state.events.len(), 1);
        assert_eq!(r.state.events[0].kind, "network_changed");
        assert_eq!(r.state.events[0].vlan, None, "event carries only the VLAN stat/sta gave");
        assert_eq!(r.state.known[A].vlan, Some(1), "stored VLAN stays as is");
        assert_eq!(r.state.known[A].network.as_deref(), Some("iot"));
    }

    #[test]
    fn new_mac_ignores_vlan_from_rest_user() {
        let core = seeded(false);
        let r = core.apply(&[cl(B, Some("192.0.2.2"), Some("lan"), Some(9))], &[], 0, NOW);
        assert_eq!(r.state.known[B].vlan, None);
        assert_eq!(r.state.events[0].vlan, None);
        let r = core.apply(&[cl(B, None, None, Some(9))], &[cl(B, Some("192.0.2.2"), Some("lan"), None)], 0, NOW);
        assert_eq!(r.state.known[B].vlan, None, "stat/sta says nothing, rest/user's VLAN is still not used");
    }

    fn full(mac: &str) -> Client {
        Client {
            mac: mac.into(),
            name: Some("test-device".into()),
            hostname: Some("test-host".into()),
            oui: Some("Acme".into()),
            first_seen: Some(100),
            last_seen: Some(200),
            ip: Some("192.0.2.5".into()),
            network: Some("lan".into()),
            vlan: None,
        }
    }

    const FIELDS: [&str; 13] = [
        "active", "first_seen", "hostname", "ip", "last_seen", "last_seen_approx", "mac", "name",
        "network", "on_dream", "randomized", "vendor", "vlan",
    ];

    #[test]
    fn stat_sta_wins_for_active_clients() {
        let user = full(A);
        let sta = Client {
            mac: A.into(), ip: Some("192.0.2.77".into()), network: Some("iot".into()), vlan: Some(107),
            last_seen: Some(9000), ..Default::default()
        };
        let snap = merge_lists(&[user], &[sta], 9100);
        let d = &snap.devices[A];
        assert_eq!((d.ip.as_deref(), d.network.as_deref(), d.vlan, d.last_seen), (Some("192.0.2.77"), Some("iot"), Some(107), Some(9000)));
        // what stat/sta does not say still comes from rest/user
        assert_eq!((d.name.as_deref(), d.oui.as_deref(), d.first_seen), (Some("test-device"), Some("Acme"), Some(100)));
        assert!(snap.active.contains(A));
        assert_eq!(snap.as_of, 9100);
    }

    #[test]
    fn offline_last_seen_is_approx() {
        let snap = merge_lists(&[full(A)], &[full(B)], NOW);
        let d = device_json(A, &known(None, None, None), &snap);
        assert_eq!((d["active"].clone(), d["last_seen_approx"].clone(), d["last_seen"].clone()), (false.into(), true.into(), 200.into()));
    }

    #[test]
    fn active_last_seen_is_not_approx() {
        let snap = merge_lists(&[full(A)], &[full(A)], NOW);
        let d = device_json(A, &known(None, None, None), &snap);
        assert_eq!((d["active"].clone(), d["last_seen_approx"].clone()), (true.into(), false.into()));
    }

    #[test]
    fn mac_no_longer_on_dream_has_stored_values_only() {
        let snap = merge_lists(&[full(B)], &[], NOW);
        let k = known(Some("192.0.2.1"), Some("lan"), Some(1));
        let d = device_json(A, &k, &snap);
        assert_eq!(d["on_dream"], false);
        assert_eq!(d["active"], false);
        assert_eq!((d["ip"].clone(), d["network"].clone(), d["vlan"].clone()), ("192.0.2.1".into(), "lan".into(), 1.into()));
        for f in ["name", "hostname", "vendor", "first_seen", "last_seen"] {
            assert!(d[f].is_null(), "{f} must be null");
        }
        assert_eq!(d["last_seen_approx"], true, "anything not active is approximate");
        assert_eq!(d["randomized"], true, "A is locally administered");
    }

    #[test]
    fn empty_oui_gives_null_vendor() {
        let (users, _) = parse_list(&body(&format!(r#"[{{"mac":"{A}","oui":""}},{{"mac":"{B}","oui":"Acme"}}]"#))).unwrap();
        let snap = merge_lists(&users, &[], NOW);
        assert!(device_json(A, &known(None, None, None), &snap)["vendor"].is_null());
        assert_eq!(device_json(B, &known(None, None, None), &snap)["vendor"], "Acme");
    }

    #[test]
    fn first_seen_comes_from_dream_or_is_null() {
        let mut c = full(A);
        c.first_seen = None;
        let snap = merge_lists(&[c, full(B)], &[], NOW);
        let k = Known { first_recorded: 555, ..Default::default() };
        assert!(device_json(A, &k, &snap)["first_seen"].is_null(), "our own first_recorded is not dream's value");
        assert_eq!(device_json(B, &k, &snap)["first_seen"], 100);
    }

    #[test]
    fn device_json_has_exactly_the_spec_fields() {
        let snap = merge_lists(&[full(A), full(B)], &[full(A)], NOW);
        let k = known(Some("192.0.2.1"), None, None);
        for mac in [A /* active */, B /* offline */, C /* no longer listed */] {
            let d = device_json(mac, &k, &snap);
            let mut keys: Vec<&str> = d.as_object().unwrap().keys().map(String::as_str).collect();
            keys.sort();
            assert_eq!(keys, FIELDS, "{mac}");
            assert_eq!(d["mac"], mac);
        }
    }

    /// A core backed by a real file, already holding A.
    fn file_core(name: &str) -> Core {
        let mut c = Core::load(scratch(name)).unwrap();
        let mut st = State { seeded: true, seeded_at: Some(1000), ..Default::default() };
        st.known.insert(A.into(), known(Some("192.0.2.1"), Some("lan"), Some(1)));
        c.save(&st).unwrap();
        c.state = st;
        c
    }

    /// Learns B as a new device and commits it, leaving one outbox entry.
    fn learn_b(c: &mut Core) {
        let r = c.apply(&[cl(A, None, None, None), cl(B, Some("192.0.2.2"), Some("lan"), None)], &[], 0, NOW);
        c.commit(r).unwrap();
        assert_eq!(c.state.outbox.len(), 1);
    }

    fn drain_with(c: &mut Core, accept: bool, sent: &mut Vec<String>) -> Drained {
        c.drain(None, NOW + 60, &mut |a: &Alert| {
            sent.push(a.body.clone());
            accept
        })
    }

    #[test]
    fn refused_alert_stays_in_outbox() {
        let mut c = file_core("refused");
        learn_b(&mut c);
        let mut sent = vec![];
        let d = drain_with(&mut c, false, &mut sent);
        assert_eq!((sent.len(), d.sent, d.store_failed), (1, 0, false));
        assert_eq!(c.state.outbox.len(), 1);
        assert_eq!(c.state.events[0].alerted_at, None);
        assert_eq!(Core::load(c.path.clone()).unwrap().state.outbox.len(), 1, "still on disk");
    }

    #[test]
    fn accepted_alert_sets_alerted_at_and_empties_outbox() {
        let mut c = file_core("accepted");
        learn_b(&mut c);
        let mut sent = vec![];
        let d = drain_with(&mut c, true, &mut sent);
        assert_eq!((sent.len(), d.sent, d.store_failed), (1, 1, false));
        assert!(c.state.outbox.is_empty());
        assert_eq!(c.state.events[0].alerted_at, Some(NOW + 60));
        assert_eq!(Core::load(c.path.clone()).unwrap().state, c.state, "saved");
        assert_eq!(drain_with(&mut c, true, &mut sent).sent, 0);
        assert_eq!(sent.len(), 1, "nothing left to send");
    }

    #[test]
    fn save_failure_sends_nothing() {
        let mut c = file_core("savefail");
        fs::remove_dir_all(c.path.parent().unwrap()).unwrap();
        let r = c.apply(&[cl(B, None, None, None)], &[], 0, NOW);
        assert!(r.changed);
        assert!(c.commit(r).is_err());
        assert!(!c.state.known.contains_key(B), "in-memory state stays as it was");
        assert!(c.state.outbox.is_empty());
        let mut sent = vec![];
        drain_with(&mut c, true, &mut sent);
        assert!(sent.is_empty(), "no send without a saved MAC");
    }

    #[test]
    fn alert_body_has_fields_and_randomized_flag() {
        let mut dev = full(A);
        dev.vlan = None;
        let plain = mac_with_first_octet(0x00);
        let snap = merge_lists(&[dev, full(&plain)], &[], NOW);
        let a = build_alert(A, &known(Some("192.0.2.1"), None, None), Some(&snap));
        for want in [A, "test-device", "Acme", "192.0.2.5", "lan", "Randomized: yes"] {
            assert!(a.body.contains(want), "{want} missing from {}", a.body);
        }
        assert!(!a.body.contains("192.0.2.1"), "snapshot wins over stored");
        let b = build_alert(&plain, &known(None, None, None), Some(&snap));
        assert!(b.body.contains("Randomized: no"));
        // hostname stands in for a missing name
        let mut h = full(B);
        h.name = None;
        let a = build_alert(B, &known(None, None, None), Some(&merge_lists(&[h], &[], NOW)));
        assert!(a.body.contains("test-host"));
    }

    #[test]
    fn alert_without_snapshot_uses_stored_values_and_unknown() {
        let a = build_alert(B, &known(Some("192.0.2.2"), Some("iot"), None), None);
        assert!(a.body.contains("192.0.2.2") && a.body.contains("iot") && a.body.contains(B));
        assert!(a.body.contains("Name: unknown") && a.body.contains("Vendor: unknown"), "{}", a.body);
        let a = build_alert(B, &known(None, None, None), None);
        assert!(a.body.contains("IP: unknown") && a.body.contains("Network: unknown"), "{}", a.body);
    }

    #[test]
    fn alert_title_names_netalertr() {
        assert!(build_alert(B, &known(None, None, None), None).title.contains("netalertr"));
    }

    #[test]
    fn reload_from_before_ack_save_sends_again_once() {
        let mut c = file_core("beforeack");
        learn_b(&mut c);
        let before_ack = fs::read(&c.path).unwrap();
        let mut sent = vec![];
        assert_eq!(drain_with(&mut c, true, &mut sent).sent, 1);
        // crash: ntfy accepted, but the ack save never reached the disk
        fs::write(&c.path, before_ack).unwrap();
        let mut c = Core::load(c.path.clone()).unwrap();
        assert_eq!(drain_with(&mut c, true, &mut sent).sent, 1);
        assert_eq!(sent.len(), 2, "one repeat");
        assert_eq!(drain_with(&mut c, true, &mut sent).sent, 0);
        assert_eq!(sent.len(), 2, "and only one");
    }

    #[test]
    fn reload_from_before_first_save_finds_mac_and_alerts() {
        let c = file_core("beforefirst"); // the file on disk knows A only
        let mut c = Core::load(c.path.clone()).unwrap();
        let lists = [cl(A, None, None, None), cl(B, None, None, None)];
        // a first run crashed before saving B; after the restart the next poll finds it
        let r = c.apply(&lists, &[], 0, NOW);
        c.commit(r).unwrap();
        let mut sent = vec![];
        assert_eq!(drain_with(&mut c, true, &mut sent).sent, 1);
        assert_eq!(sent.len(), 1);
        assert!(sent[0].contains(B));
    }

    #[test]
    fn ack_save_failure_keeps_entry_and_reports_store_failed() {
        let mut c = file_core("ackfail");
        learn_b(&mut c);
        fs::remove_dir_all(c.path.parent().unwrap()).unwrap(); // the next save fails
        let mut sent = vec![];
        let d = drain_with(&mut c, true, &mut sent);
        assert_eq!((sent.len(), d.sent, d.store_failed), (1, 0, true));
        assert_eq!(c.state.outbox.len(), 1, "entry kept");
        assert_eq!(c.state.events[0].alerted_at, None);
    }

    fn drain_at(c: &mut Core, now: i64, sent: &mut Vec<String>) -> Drained {
        c.drain(None, now, &mut |a: &Alert| {
            sent.push(a.body.clone());
            true
        })
    }

    #[test]
    fn ack_save_failure_sends_once_across_failures_and_recovery() {
        let mut c = file_core("ackonce");
        learn_b(&mut c);
        let dir = c.path.parent().unwrap().to_path_buf();
        fs::remove_dir_all(&dir).unwrap();
        let mut sent = vec![];
        let d = drain_at(&mut c, NOW + 60, &mut sent);
        assert_eq!((d.sent, d.store_failed), (0, true));
        for t in [120, 180] {
            let d = drain_at(&mut c, NOW + t, &mut sent);
            assert_eq!((d.sent, d.store_failed), (0, true), "still failing, and still no send");
        }
        assert_eq!(sent.len(), 1);
        fs::create_dir_all(&dir).unwrap(); // the disk recovers
        let d = drain_at(&mut c, NOW + 240, &mut sent);
        assert!(!d.store_failed);
        assert_eq!(sent.len(), 1, "exactly one send overall");
        assert!(c.state.outbox.is_empty() && c.acks.is_empty());
        let disk = Core::load(c.path.clone()).unwrap().state;
        assert!(disk.outbox.is_empty());
        assert_eq!(disk.events[0].alerted_at, Some(NOW + 60), "the first acceptance time");
        assert_eq!(disk, c.state);
    }

    #[test]
    fn commit_during_pending_acks_keeps_them_and_sends_nothing() {
        let mut c = file_core("ackcommit");
        learn_b(&mut c);
        let dir = c.path.parent().unwrap().to_path_buf();
        fs::remove_dir_all(&dir).unwrap();
        let mut sent = vec![];
        drain_at(&mut c, NOW + 60, &mut sent); // B accepted, ack save fails
        fs::create_dir_all(&dir).unwrap();
        // a poll finds C while B's ack is pending: commit saves, and sends nothing itself
        let r = c.apply(&[cl(A, None, None, None), cl(B, None, None, None), cl(C, None, None, None)], &[], 0, NOW + 100);
        c.commit(r).unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(c.acks.len(), 1, "pending ack survives the commit");
        assert_eq!(c.state.outbox.len(), 2, "B still listed until the ack is saved");
        let d = drain_at(&mut c, NOW + 200, &mut sent);
        assert_eq!((d.sent, d.store_failed), (1, false));
        assert_eq!(sent.len(), 2, "B once, C once");
        assert!(sent[0].contains(B) && sent[1].contains(C));
        assert!(c.state.outbox.is_empty() && c.acks.is_empty());
        let by_mac = |m: &str| c.state.events.iter().find(|e| e.mac == m && e.kind == "new").unwrap().alerted_at;
        assert_eq!((by_mac(B), by_mac(C)), (Some(NOW + 60), Some(NOW + 200)));
    }

    // ---- health ----

    fn many(n: usize, f: impl Fn(&mut Client)) -> Vec<Client> {
        (0..n)
            .map(|i| {
                let mut c = Client {
                    mac: format!("02:00:00:00:{:02x}:{:02x}", i / 256, i % 256),
                    name: Some("test-device".into()),
                    hostname: Some("test-host".into()),
                    oui: Some("Acme".into()),
                    first_seen: Some(1),
                    last_seen: Some(2),
                    ip: Some("192.0.2.5".into()),
                    network: Some("lan".into()),
                    vlan: Some(1),
                };
                f(&mut c);
                c
            })
            .collect()
    }

    fn hcore(seeded: bool) -> Core {
        Core::new(PathBuf::new(), State { seeded, seeded_at: seeded.then_some(0), ..Default::default() })
    }

    fn good(c: &mut Core, users: usize, now: i64) {
        c.health.record_good(&many(users, |_| {}), &many(3, |_| {}), 0, now);
    }

    fn reasons(v: &Value) -> Vec<&str> {
        v["reasons"].as_array().unwrap().iter().map(|r| r.as_str().unwrap()).collect()
    }

    #[test]
    fn fresh_poll_is_ok() {
        let mut c = hcore(true);
        good(&mut c, 10, 1000);
        let (code, v) = c.health(1100);
        assert_eq!(code, 200);
        assert_eq!(v["status"], "ok");
        assert!(reasons(&v).is_empty());
        assert_eq!(v["last_good_poll"], 1000);
        assert!(v["last_error"].is_null());
    }

    #[test]
    fn stale_after_30_minutes() {
        let mut c = hcore(true);
        good(&mut c, 10, 0);
        let (code, v) = c.health(1801);
        assert_eq!(code, 503);
        assert_eq!(v["status"], "degraded");
        assert_eq!(reasons(&v), ["stale"]);
    }

    #[test]
    fn at_30_minutes_is_not_stale() {
        let mut c = hcore(true);
        good(&mut c, 10, 0);
        assert_eq!(c.health(1800).0, 200);
    }

    #[test]
    fn restart_starts_the_stale_clock() {
        let mut old = hcore(true);
        good(&mut old, 10, 0);
        assert_eq!(old.health(5000).0, 503, "the old process would be stale by now");
        // restart at 5000: no good poll yet, but the clock begins at process start
        let mut new = hcore(true);
        new.health.started_at = 5000;
        assert_eq!(new.health(5000 + 1800).0, 200);
        let (code, v) = new.health(5000 + 1801);
        assert_eq!((code, reasons(&v)), (503, vec!["stale"]));
    }

    #[test]
    fn seeding_replaces_stale() {
        let c = hcore(false);
        assert_eq!(c.health(1800).0, 200, "within 30 minutes of start, unseeded is fine");
        let (code, v) = c.health(1801);
        assert_eq!(code, 503);
        assert_eq!(reasons(&v), ["seeding"], "seeding replaces stale");
    }

    #[test]
    fn list_shrunk_latches_against_highest_count() {
        let mut c = hcore(true);
        good(&mut c, 58, 0);
        assert_eq!(c.health(10).0, 200);
        good(&mut c, 20, 300);
        let (code, v) = c.health(310);
        assert_eq!((code, reasons(&v)), (503, vec!["list_shrunk"]));
        good(&mut c, 20, 600);
        let (code, v) = c.health(610);
        assert_eq!((code, reasons(&v)), (503, vec!["list_shrunk"]), "20 is still under half of 58");
    }

    #[test]
    fn list_shrunk_clears_when_recovered() {
        let mut c = hcore(true);
        good(&mut c, 58, 0);
        good(&mut c, 20, 300);
        assert_eq!(c.health(310).0, 503);
        good(&mut c, 29, 600); // exactly half is not under half
        let (code, v) = c.health(610);
        assert_eq!((code, reasons(&v)), (200, vec![]));
        // the window restarted at 29: a drop to 14 is under half of 29
        good(&mut c, 14, 900);
        assert_eq!(c.health(910).0, 503);
    }

    #[test]
    fn schema_changed_names_the_field() {
        for field in ["oui", "last_ip", "ip", "network"] {
            let mut c = hcore(true);
            let empty = |f: &str| {
                let f = f.to_string();
                move |c: &mut Client| match f.as_str() {
                    "oui" => c.oui = None,
                    "last_ip" | "ip" => c.ip = None,
                    _ => c.network = None,
                }
            };
            let (users, stas) = match field {
                "oui" | "last_ip" => (many(5, empty(field)), many(3, |_| {})),
                _ => (many(5, |_| {}), many(3, empty(field))),
            };
            c.health.record_good(&users, &stas, 0, 100);
            let (code, v) = c.health(110);
            assert_eq!(code, 503, "{field}");
            assert_eq!(reasons(&v), [format!("schema_changed:{field}")], "{field}");
        }
    }

    #[test]
    fn partial_coverage_does_not_degrade() {
        let mut c = hcore(true);
        let mut users = many(3, |_| {});
        users[0].oui = None;
        c.health.record_good(&users, &many(3, |_| {}), 0, 100);
        let (code, v) = c.health(110);
        assert_eq!((code, reasons(&v)), (200, vec![]));
        assert_eq!(v["counts"]["coverage"]["rest_user"]["oui"], 2);
    }

    #[test]
    fn alerts_stuck_after_one_hour() {
        let mut c = hcore(true);
        c.state.outbox.push(Outbox { mac: A.into(), queued_at: 0 });
        good(&mut c, 10, 3600);
        assert_eq!(c.health(3600).0, 200, "exactly an hour is not stuck");
        good(&mut c, 10, 3601);
        let (code, v) = c.health(3601);
        assert_eq!((code, reasons(&v)), (503, vec!["alerts_stuck"]));
    }

    #[test]
    fn store_failed_is_degraded() {
        // from commit
        let mut c = file_core("hstore");
        good(&mut c, 10, NOW);
        let dir = c.path.parent().unwrap().to_path_buf();
        fs::remove_dir_all(&dir).unwrap();
        let r = c.apply(&[cl(A, None, None, None), cl(B, None, None, None)], &[], 0, NOW);
        assert!(c.commit(r).is_err());
        let (code, v) = c.health(NOW);
        assert_eq!((code, reasons(&v)), (503, vec!["store_failed"]));
        // an unchanged poll saves nothing and clears nothing; a working save clears it
        let r = c.apply(&[cl(A, None, None, None)], &[], 0, NOW);
        assert!(!r.changed);
        c.commit(r).unwrap();
        assert_eq!(c.health(NOW).0, 503);
        fs::create_dir_all(&dir).unwrap();
        let r = c.apply(&[cl(A, None, None, None), cl(B, None, None, None)], &[], 0, NOW);
        c.commit(r).unwrap();
        assert_eq!(c.health(NOW).0, 200);
        // from drain
        fs::remove_dir_all(&dir).unwrap();
        let mut sent = vec![];
        assert!(drain_with(&mut c, true, &mut sent).store_failed);
        let (code, v) = c.health(NOW);
        assert_eq!((code, reasons(&v)), (503, vec!["store_failed"]));
        fs::create_dir_all(&dir).unwrap();
        drain_with(&mut c, true, &mut sent);
        assert_eq!(c.health(NOW).0, 200);
    }

    #[test]
    fn events_capped_stays_200() {
        let mut c = hcore(true);
        good(&mut c, 10, 100);
        for i in 0..5000 {
            c.state.events.push(Event { at: i, mac: A.into(), kind: "ip_changed".into(), ..Default::default() });
        }
        let (code, v) = c.health(110);
        assert_eq!(code, 200);
        assert_eq!(v["status"], "ok");
        assert_eq!(reasons(&v), ["events_capped"]);
        assert_eq!(v["counts"]["events_kept"], 5000);
    }

    #[test]
    fn health_holds_no_client_data() {
        let mut c = hcore(true);
        c.state.known.insert("02:00:00:00:00:cd".into(), known(Some("192.0.2.222"), Some("MARK-NET"), None));
        c.state.outbox.push(Outbox { mac: "02:00:00:00:00:cd".into(), queued_at: 5 });
        let users = many(4, |c| {
            c.name = Some("MARK-NAME".into());
            c.hostname = Some("MARK-HOST".into());
            c.oui = Some("MARK-OUI".into());
            c.network = Some("MARK-NET".into());
            c.ip = Some("192.0.2.222".into());
        });
        c.health.record_good(&users, &many(2, |_| {}), 1, 100);
        c.health.record_error(&PollError::Http(401));
        let text = c.health(110).1.to_string();
        for m in ["MARK-", "192.0.2.", "02:00:00:00:", "test-device", "Acme"] {
            assert!(!text.contains(m), "{m} found in {text}");
        }
    }

    #[test]
    fn last_error_is_a_fixed_class() {
        let cases = [
            (PollError::NotJson, "not_json"),
            (PollError::BadRc, "bad_rc"),
            (PollError::Empty, "empty_list"),
            (PollError::AllBadMacs, "all_bad_macs"),
            (PollError::Http(401), "http_401"),
            (PollError::Timeout, "timeout"),
            (PollError::Network, "network"),
        ];
        for (e, class) in cases {
            let mut c = hcore(true);
            c.health.record_error(&e);
            assert_eq!(c.health(10).1["last_error"], class);
        }
        // a good poll clears it
        let mut c = hcore(true);
        c.health.record_error(&PollError::Timeout);
        good(&mut c, 5, 20);
        assert!(c.health(30).1["last_error"].is_null());
    }

    #[test]
    fn health_has_every_count_field() {
        let mut c = hcore(true);
        c.state.known.insert(A.into(), known(None, None, None));
        c.state.outbox.push(Outbox { mac: A.into(), queued_at: 40 });
        c.health.record_good(&many(5, |_| {}), &many(3, |_| {}), 2, 100);
        let (_, v) = c.health(100);
        let keys = |v: &Value| {
            let mut k: Vec<String> = v.as_object().unwrap().keys().cloned().collect();
            k.sort();
            k
        };
        assert_eq!(keys(&v), ["counts", "last_error", "last_good_poll", "reasons", "status"]);
        let n = &v["counts"];
        assert_eq!(
            keys(n),
            ["coverage", "events_kept", "known_macs", "outbox_oldest_age_secs", "outbox_size", "rest_user_clients", "skipped_records", "stat_sta_clients"]
        );
        assert_eq!(
            (n["known_macs"].clone(), n["rest_user_clients"].clone(), n["stat_sta_clients"].clone(), n["skipped_records"].clone()),
            (1.into(), 5.into(), 3.into(), 2.into())
        );
        assert_eq!((n["outbox_size"].clone(), n["outbox_oldest_age_secs"].clone(), n["events_kept"].clone()), (1.into(), 60.into(), 0.into()));
        assert_eq!(keys(&n["coverage"]), ["rest_user", "stat_sta"]);
        assert_eq!(keys(&n["coverage"]["rest_user"]), ["first_seen", "hostname", "last_ip", "last_seen", "name", "network", "oui"]);
        assert_eq!(keys(&n["coverage"]["stat_sta"]), ["hostname", "ip", "last_seen", "name", "network", "oui", "vlan"]);
        assert_eq!(n["coverage"]["rest_user"]["oui"], 5);
        // empty outbox: no oldest age
        c.state.outbox.clear();
        assert!(c.health(100).1["counts"]["outbox_oldest_age_secs"].is_null());
    }

    // ---- API ----

    const TOK: &str = "test-api-token-0123456789";

    fn api_core() -> Core {
        let mut c = hcore(true);
        c.api_token = TOK.into();
        c.state.known.insert(A.into(), known(Some("192.0.2.1"), Some("lan"), Some(1)));
        c.state.known.insert(B.into(), known(None, None, None));
        c.snapshot = Some(merge_lists(&[full(A)], &[full(A)], NOW));
        c
    }

    fn get(c: &Core, url: &str) -> Response {
        route("GET", url, Some(&format!("Bearer {TOK}")), c, NOW + 5)
    }

    fn json(r: &Response) -> Value {
        assert_eq!(r.1, JSON);
        serde_json::from_str(&r.2).unwrap()
    }

    fn ev(at: i64, mac: &str, kind: &str) -> Event {
        Event { at, mac: mac.into(), kind: kind.into(), ..Default::default() }
    }

    #[test]
    fn root_needs_no_token_and_holds_no_data() {
        let c = api_core();
        let (code, ct, body) = route("GET", "/", None, &c, NOW);
        assert_eq!((code, ct), (200, TEXT));
        for m in [A, B, "192.0.2.", "test-device", "Acme", TOK] {
            assert!(!body.contains(m), "{m} in root");
        }
        for path in ["/devices", "/events", "/health"] {
            assert!(body.contains(path), "{path} documented");
        }
    }

    #[test]
    fn missing_and_wrong_token_get_401() {
        let c = api_core();
        let paths = ["/devices", "/devices/02:00:00:00:00:0a", "/devices/nope", "/events", "/events?since=1", "/health", "/nonexistent"];
        let wrong = format!("Bearer {}", TOK.to_uppercase());
        let short = &format!("Bearer {}", &TOK[..TOK.len() - 1]);
        let long = &format!("Bearer {TOK}x");
        for p in paths {
            for auth in [None, Some(wrong.as_str()), Some(short.as_str()), Some(long.as_str()), Some("Bearer "), Some("Bearer"), Some(TOK), Some("Basic dGVzdA==")] {
                let (code, _, body) = route("GET", p, auth, &c, NOW);
                assert_eq!(code, 401, "{p} {auth:?}");
                for m in [A, "192.0.2.", TOK] {
                    assert!(!body.contains(m));
                }
            }
        }
        // a server started without a token accepts nothing, not even an empty one
        let mut open = api_core();
        open.api_token.clear();
        assert_eq!(route("GET", "/devices", Some("Bearer "), &open, NOW).0, 401);
        assert_eq!(route("GET", "/devices", None, &open, NOW).0, 401);
    }

    #[test]
    fn non_get_gets_405() {
        let c = api_core();
        let auth = format!("Bearer {TOK}");
        for m in ["POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS"] {
            for p in ["/devices", "/events", "/health", "/devices/02:00:00:00:00:0a", "/nonexistent"] {
                assert_eq!(route(m, p, Some(&auth), &c, NOW).0, 405, "{m} {p}");
            }
            assert_eq!(route(m, "/", None, &c, NOW).0, 405, "{m} /");
            // the token check comes first: without one a caller learns only 401
            assert_eq!(route(m, "/devices", None, &c, NOW).0, 401, "{m} unauthenticated");
        }
    }

    #[test]
    fn devices_503_before_first_good_poll() {
        let mut c = api_core();
        c.snapshot = None;
        assert_eq!(get(&c, "/devices").0, 503);
        assert_eq!(get(&c, "/devices/02:00:00:00:00:0a").0, 503);
        assert_eq!(get(&c, "/events").0, 200, "events come from the store");
    }

    #[test]
    fn devices_serves_last_snapshot_after_failed_poll_with_as_of() {
        let mut c = api_core();
        c.health.record_error(&PollError::Http(401));
        let r = route("GET", "/devices", Some(&format!("Bearer {TOK}")), &c, NOW + 9000);
        assert_eq!(r.0, 200);
        let v = json(&r);
        assert_eq!(v["as_of"], NOW);
        let list = v["devices"].as_array().unwrap();
        assert_eq!(list.len(), 2, "every known device, including one dream does not list");
        assert_eq!(list[0]["mac"], A);
        assert_eq!(list[0]["on_dream"], true);
        assert_eq!((list[1]["mac"].clone(), list[1]["on_dream"].clone()), (B.into(), false.into()));
    }

    #[test]
    fn device_lookup_accepts_any_case() {
        let c = api_core();
        for url in ["/devices/02:00:00:00:00:0a", "/devices/02:00:00:00:00:0A"] {
            let r = get(&c, url);
            assert_eq!(r.0, 200, "{url}");
            assert_eq!(json(&r)["mac"], A);
        }
    }

    #[test]
    fn malformed_mac_400() {
        let c = api_core();
        for url in ["/devices/nope", "/devices/", "/devices/02:00:00:00:00", "/devices/02-00-00-00-00-0a", "/devices/zz:00:00:00:00:0a", "/devices/a/b"] {
            assert_eq!(get(&c, url).0, 400, "{url}");
        }
        let mut none = api_core();
        none.snapshot = None;
        assert_eq!(get(&none, "/devices/nope").0, 400, "malformed wins over 503");
    }

    #[test]
    fn unknown_mac_404() {
        let c = api_core();
        assert_eq!(get(&c, "/devices/02:00:00:00:00:99").0, 404);
        assert_eq!(get(&c, "/nonexistent").0, 404, "unknown paths only after auth");
        assert_eq!(get(&c, "/devices/02:00:00:00:00:0a/extra").0, 400);
    }

    #[test]
    fn events_since_filters_oldest_first() {
        let mut c = api_core();
        c.state.events = vec![ev(300, A, "ip_changed"), ev(100, B, "ip_changed"), ev(200, A, "network_changed")];
        let ats = |url: &str| -> Vec<i64> {
            let r = get(&c, url);
            assert_eq!(r.0, 200);
            json(&r)["events"].as_array().unwrap().iter().map(|e| e["at"].as_i64().unwrap()).collect()
        };
        assert_eq!(ats("/events?since=200"), [200, 300], "at or after, oldest first");
        assert_eq!(ats("/events?since=301"), Vec::<i64>::new());
        assert_eq!(ats("/events?other=1&since=100"), [100, 200, 300]);
    }

    #[test]
    fn events_no_since_returns_all() {
        let mut c = api_core();
        c.state.events = vec![ev(300, A, "ip_changed"), ev(100, B, "ip_changed")];
        let v = json(&get(&c, "/events"));
        let ats: Vec<i64> = v["events"].as_array().unwrap().iter().map(|e| e["at"].as_i64().unwrap()).collect();
        assert_eq!(ats, [100, 300]);
    }

    #[test]
    fn malformed_since_400() {
        let c = api_core();
        for q in ["abc", "", "-", "1.5", "99999999999999999999", "1,2", " 5"] {
            assert_eq!(get(&c, &format!("/events?since={q}")).0, 400, "since={q:?}");
        }
    }

    #[test]
    fn no_token_appears_in_any_response() {
        let marks = ["MARK-API-TOKEN", "MARK-UNIFI-KEY", "MARK-NTFY-TOKEN", "MARK-WRONG-GUESS"];
        let mut c = api_core();
        c.api_token = marks[0].into();
        let auth = format!("Bearer {}", marks[0]);
        let bad = format!("Bearer {}", marks[3]);
        let urls = ["/", "/devices", "/devices/02:00:00:00:00:0a", "/devices/nope", "/devices/02:00:00:00:00:99", "/events", "/events?since=x", "/health", "/nonexistent"];
        c.health.record_error(&PollError::Http(401));
        let mut n = 0;
        for u in urls {
            for (m, a) in [("GET", Some(auth.as_str())), ("GET", Some(bad.as_str())), ("GET", None), ("POST", Some(auth.as_str()))] {
                let (_, _, body) = route(m, u, a, &c, NOW);
                for mark in marks {
                    assert!(!body.contains(mark), "{mark} in {m} {u} response: {body}");
                }
                n += 1;
            }
        }
        assert_eq!(n, 36);
    }

    #[test]
    fn event_json_has_exactly_the_spec_fields() {
        let mut c = api_core();
        c.state.events = vec![
            Event { alerted_at: Some(NOW), ..ev(1, A, "new") },
            ev(2, B, "new"),
            Event { from: Some("192.0.2.1".into()), to: Some("192.0.2.2".into()), ..ev(3, A, "ip_changed") },
            Event { from: Some("lan".into()), to: Some("iot".into()), vlan: Some(107), ..ev(4, A, "network_changed") },
        ];
        let v = json(&get(&c, "/events"));
        let keys = |e: &Value| {
            let mut k: Vec<String> = e.as_object().unwrap().keys().cloned().collect();
            k.sort();
            k
        };
        let ev_ = v["events"].as_array().unwrap();
        let base = ["at", "from", "mac", "to", "type", "vlan"];
        let with = ["alerted_at", "at", "from", "mac", "to", "type", "vlan"];
        assert_eq!(keys(&ev_[0]), with);
        assert_eq!(keys(&ev_[1]), with, "a new event not yet alerted shows alerted_at: null");
        assert!(ev_[1]["alerted_at"].is_null());
        assert_eq!(ev_[0]["alerted_at"], NOW);
        assert_eq!(keys(&ev_[2]), base);
        assert_eq!(keys(&ev_[3]), base);
        assert_eq!(ev_[3]["type"], "network_changed");
        assert_eq!(ev_[3]["vlan"], 107);
    }

    #[test]
    fn times_are_epoch_and_unknowns_null() {
        let mut c = api_core();
        c.state.events = vec![ev(NOW - 1, B, "new")];
        let d = json(&get(&c, "/devices/02:00:00:00:00:0b"));
        for f in ["name", "hostname", "vendor", "ip", "network", "vlan", "first_seen", "last_seen"] {
            assert!(d[f].is_null(), "{f}");
        }
        let a = json(&get(&c, "/devices/02:00:00:00:00:0a"));
        assert!(a["first_seen"].is_i64() && a["last_seen"].is_i64(), "epoch seconds, not strings");
        let l = json(&get(&c, "/devices"));
        assert!(l["as_of"].is_i64());
        let e = json(&get(&c, "/events"));
        assert!(e["events"][0]["at"].is_i64());
        let h = json(&get(&c, "/health"));
        assert!(h["last_good_poll"].is_null(), "unknown time is null, not 0");
    }

    #[test]
    fn list_shrunk_baseline_holds_through_schema_degraded_polls() {
        let mut c = hcore(true);
        good(&mut c, 100, 0);
        // dream's schema changes (oui gone) while the list also shrinks
        for (n, t) in [(60, 300), (40, 600)] {
            c.health.record_good(&many(n, |c| c.oui = None), &many(3, |_| {}), 0, t);
        }
        let (code, v) = c.health(610);
        assert_eq!(code, 503);
        let r = reasons(&v);
        assert!(r.contains(&"list_shrunk") && r.contains(&"schema_changed:oui"), "{r:?}: 40 is under half of 100");
        // the baseline only moves on a poll with neither reason
        good(&mut c, 60, 900);
        assert_eq!(c.health(910).0, 200);
        good(&mut c, 29, 1200);
        assert_eq!(reasons(&c.health(1210).1), ["list_shrunk"], "now the window is 60");
    }
}
