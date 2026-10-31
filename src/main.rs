#![allow(dead_code)] // pieces are wired up in later steps

use serde_json::Value;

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
}
