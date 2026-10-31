#![allow(dead_code)] // pieces are wired up in later steps

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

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
}

impl Core {
    fn load(path: PathBuf) -> Result<Self, String> {
        let state = match fs::read(&path) {
            Ok(b) => serde_json::from_slice(&b)
                // Refuse to start: a blank state would silently forget every known device.
                .map_err(|e| format!("{} is corrupt: {e}", path.display()))?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => State::default(),
            Err(e) => return Err(format!("read {}: {e}", path.display())),
        };
        Ok(Core { path, state })
    }

    /// Writes `state`, not `self.state`, so a caller can save a clone and swap it in
    /// only on success. Write, fsync, rename, fsync the directory: a crash leaves the
    /// old file or the new one, never half of one.
    fn save(&self, state: &State) -> std::io::Result<()> {
        let tmp = self.path.with_extension("tmp");
        let mut f = fs::File::create(&tmp)?;
        f.write_all(&serde_json::to_vec(state)?)?;
        f.sync_all()?;
        fs::rename(&tmp, &self.path)?;
        fs::File::open(self.path.parent().unwrap_or(Path::new(".")))?.sync_all()
    }
}

fn main() {}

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

    #[test]
    fn mac_is_lowercased() {
        let b = body(r#"[{"mac":"02:AA:BB:CC:DD:EE"}]"#);
        assert_eq!(parse_list(&b).unwrap().0[0].mac, "02:aa:bb:cc:dd:ee");
        assert_eq!(norm_mac("02:AA:BB:CC:DD:EE").as_deref(), Some("02:aa:bb:cc:dd:ee"));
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
        assert!(is_randomized("fe:00:00:00:00:01"));
        assert!(!is_randomized("00:00:00:00:00:02"));
        assert!(!is_randomized("00:00:00:00:00:04"));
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
        let core = Core { path: p.clone(), state: State::default() };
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
        Core { path: p.clone(), state: State::default() }.save(&st).unwrap();
        let bytes = String::from_utf8(fs::read(&p).unwrap()).unwrap();
        for m in ["MARK-NAME-1", "MARK-HOST-2", "MARK-OUI-3", "987654321"] {
            assert!(!bytes.contains(m), "{m} leaked into the state file");
        }
        assert!(bytes.contains("192.0.2.5"), "sanity: stored values are present");
    }
}
