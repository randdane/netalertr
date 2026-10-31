//! The real binary against a fake `dream` and a fake ntfy, killed with SIGKILL mid-run.
//! Invented data and fake tokens only; state lives in a temp dir outside the repo.
use serde_json::{Value, json};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const A: &str = "02:00:00:00:00:0a";
const B: &str = "02:00:00:00:00:0b";
const C: &str = "02:00:00:00:00:0c";
const D: &str = "02:00:00:00:00:0d";
const UNIFI_KEY: &str = "test-unifi-key-MARK";
const NTFY_TOKEN: &str = "test-ntfy-token-MARK";
const API_TOKEN: &str = "test-api-token-MARK";
const USERS_PATH: &str = "/proxy/network/api/s/default/rest/user";
const STAS_PATH: &str = "/proxy/network/api/s/default/stat/sta";

#[derive(Clone, Copy, PartialEq)]
enum Ntfy {
    Up,
    Refuse,
    Hang,
    /// Answers with this 3xx and a Location pointing at `/redirect-target`.
    Redirect(u16),
}

struct FakeState {
    users: String,
    stas: String,
    users_status: Option<u16>,
    stas_status: Option<u16>,
    hang_dream: bool,
    ntfy: Ntfy,
    /// (Authorization header, JSON body) of every accepted message.
    sent: Vec<(String, Value)>,
    ntfy_attempts: usize,
    /// (path, X-API-KEY) of every request to the fake dream.
    hits: Vec<(String, Option<String>)>,
    /// (X-API-KEY) of every request that reached `/redirect-target`, which only a
    /// followed redirect can do. It answers 200 with a valid list, so following looks fine.
    redirect_hits: Vec<Option<String>>,
}

struct Fake {
    port: u16,
    st: Arc<Mutex<FakeState>>,
}

fn users_body(macs: &[&str], oui: bool) -> String {
    let data: Vec<Value> = macs
        .iter()
        .enumerate()
        .map(|(i, m)| {
            json!({
                "mac": m.to_uppercase(), "name": if *m == C { "T\u{eb}st-D\u{e9}vice" } else { "test-device" },
                "oui": if oui { "Acme" } else { "" }, "first_seen": 1, "last_seen": 2,
                "last_ip": format!("192.0.2.{}", i + 10), "last_connection_network_name": "lan",
            })
        })
        .collect();
    json!({"meta": {"rc": "ok"}, "data": data}).to_string()
}

fn stas_body(macs: &[&str]) -> String {
    let data: Vec<Value> = macs
        .iter()
        .enumerate()
        .map(|(i, m)| json!({"mac": m, "ip": format!("192.0.2.{}", i + 10), "network": "lan", "vlan": 1}))
        .collect();
    json!({"meta": {"rc": "ok"}, "data": data}).to_string()
}

fn location() -> tiny_http::Header {
    tiny_http::Header::from_bytes(&b"Location"[..], &b"/redirect-target"[..]).unwrap()
}

fn handle(mut r: tiny_http::Request, st: Arc<Mutex<FakeState>>) {
    let url = r.url().to_string();
    if url == "/redirect-target" {
        let key = r.headers().iter().find(|h| h.field.equiv("X-API-KEY")).map(|h| h.value.to_string());
        let body = {
            let mut s = st.lock().unwrap();
            s.redirect_hits.push(key);
            s.users.clone()
        };
        let _ = r.respond(tiny_http::Response::from_string(body));
    } else if url == USERS_PATH || url == STAS_PATH {
        let key = r.headers().iter().find(|h| h.field.equiv("X-API-KEY")).map(|h| h.value.to_string());
        let (hang, status, body) = {
            let mut s = st.lock().unwrap();
            s.hits.push((url.clone(), key));
            let users = url == USERS_PATH;
            (s.hang_dream, if users { s.users_status } else { s.stas_status }, if users { s.users.clone() } else { s.stas.clone() })
        };
        if hang {
            std::thread::sleep(Duration::from_secs(6));
        }
        let _ = match status {
            Some(code) if (300..400).contains(&code) => r.respond(tiny_http::Response::empty(code).with_header(location())),
            Some(code) => r.respond(tiny_http::Response::empty(code)),
            None => r.respond(tiny_http::Response::from_string(body)),
        };
    } else {
        let auth = r.headers().iter().find(|h| h.field.equiv("Authorization")).map(|h| h.value.to_string()).unwrap_or_default();
        let mut b = String::new();
        r.as_reader().read_to_string(&mut b).unwrap();
        let mode = {
            let mut s = st.lock().unwrap();
            s.ntfy_attempts += 1;
            s.ntfy
        };
        match mode {
            Ntfy::Up => {
                st.lock().unwrap().sent.push((auth, serde_json::from_str(&b).unwrap()));
                let _ = r.respond(tiny_http::Response::empty(200));
            }
            Ntfy::Refuse => {
                let _ = r.respond(tiny_http::Response::empty(403));
            }
            Ntfy::Redirect(code) => {
                let _ = r.respond(tiny_http::Response::empty(code).with_header(location()));
            }
            Ntfy::Hang => {
                std::thread::sleep(Duration::from_secs(20));
                let _ = r.respond(tiny_http::Response::empty(200));
            }
        }
    }
}

impl Fake {
    fn start(users: &[&str], stas: &[&str]) -> Fake {
        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let port = server.server_addr().to_ip().unwrap().port();
        let st = Arc::new(Mutex::new(FakeState {
            users: users_body(users, true),
            stas: stas_body(stas),
            users_status: None,
            stas_status: None,
            hang_dream: false,
            ntfy: Ntfy::Up,
            sent: vec![],
            ntfy_attempts: 0,
            hits: vec![],
            redirect_hits: vec![],
        }));
        let s = st.clone();
        std::thread::spawn(move || {
            for r in server.incoming_requests() {
                let s = s.clone();
                std::thread::spawn(move || handle(r, s));
            }
        });
        Fake { port, st }
    }
    fn set(&self, f: impl FnOnce(&mut FakeState)) {
        f(&mut self.st.lock().unwrap());
    }
    fn sent(&self) -> Vec<(String, Value)> {
        self.st.lock().unwrap().sent.clone()
    }
    fn redirect_hits(&self) -> usize {
        self.st.lock().unwrap().redirect_hits.len()
    }
    fn attempts(&self) -> usize {
        self.st.lock().unwrap().ntfy_attempts
    }
}

/// Nothing listens here, and being a low port nothing else will grab it: connections are refused.
const CLOSED: u16 = 1;

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

struct App {
    child: Child,
    port: u16,
    logs: Arc<Mutex<String>>,
}

impl Drop for App {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl App {
    fn kill(mut self) -> String {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
        std::thread::sleep(Duration::from_millis(100)); // let the readers drain the pipes
        let l = self.logs.lock().unwrap().clone();
        l
    }
    fn logs(&self) -> String {
        self.logs.lock().unwrap().clone()
    }
    fn health(&self) -> (u16, Value) {
        health(self.port)
    }
}

/// `unifi` and `ntfy` are ports on 127.0.0.1; pass `CLOSED` for an unreachable `dream`.
/// The service's own port is picked then released, so another process can take it in
/// between; if the service dies at once, try again on a new port.
fn start(unifi: u16, ntfy: u16, state: &Path, extra: &[(&str, &str)]) -> App {
    for _ in 0..5 {
        if let Some(app) = try_start(unifi, ntfy, state, extra) {
            return app;
        }
    }
    panic!("the service would not start");
}

fn try_start(unifi: u16, ntfy: u16, state: &Path, extra: &[(&str, &str)]) -> Option<App> {
    let port = free_port();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_netalertr"));
    cmd.envs([
        ("PORT", port.to_string()),
        ("UNIFI_URL", format!("http://127.0.0.1:{unifi}/proxy/network")),
        ("UNIFI_API_KEY", UNIFI_KEY.into()),
        ("NTFY_URL", format!("http://127.0.0.1:{ntfy}")),
        ("NTFY_TOPIC", "test-topic".into()),
        ("NTFY_TOKEN", NTFY_TOKEN.into()),
        ("API_TOKEN", API_TOKEN.into()),
        ("POLL_SECS", "1".into()),
        ("DRAIN_SECS", "1".into()),
        ("HTTP_TIMEOUT_SECS", "2".into()),
        ("STATE_PATH", state.display().to_string()),
    ])
    .envs(extra.iter().copied())
    .stdout(Stdio::piped())
    .stderr(Stdio::piped());
    let mut child = cmd.spawn().unwrap();
    let logs: Arc<Mutex<String>> = Arc::default();
    for pipe in [child.stdout.take().map(|p| Box::new(p) as Box<dyn Read + Send>), child.stderr.take().map(|p| Box::new(p) as Box<dyn Read + Send>)] {
        let l = logs.clone();
        let mut pipe = pipe.unwrap();
        std::thread::spawn(move || {
            let mut buf = [0u8; 1024];
            while let Ok(n) = pipe.read(&mut buf) {
                if n == 0 {
                    break;
                }
                l.lock().unwrap().push_str(&String::from_utf8_lossy(&buf[..n]));
            }
        });
    }
    let mut app = App { child, port, logs };
    let t = Instant::now();
    loop {
        if app.child.try_wait().unwrap().is_some() {
            return None; // died at once: the port was taken
        }
        if ureq::get(&format!("http://127.0.0.1:{port}/")).timeout(Duration::from_secs(1)).call().is_ok() {
            return Some(app);
        }
        assert!(t.elapsed() < Duration::from_secs(15), "timed out: the server answers");
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn health(port: u16) -> (u16, Value) {
    let r = ureq::get(&format!("http://127.0.0.1:{port}/health"))
        .set("Authorization", &format!("Bearer {API_TOKEN}"))
        .timeout(Duration::from_secs(2))
        .call();
    match r {
        Ok(r) => (r.status(), r.into_json().unwrap()),
        Err(ureq::Error::Status(c, r)) => (c, r.into_json().unwrap()),
        Err(e) => panic!("health: {e}"),
    }
}

fn wait(what: &str, mut f: impl FnMut() -> bool) {
    let t = Instant::now();
    while !f() {
        assert!(t.elapsed() < Duration::from_secs(15), "timed out: {what}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// A scratch dir outside the repo, and the state file path inside it.
fn scratch(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("netalertr-e2e-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d.join("state.json")
}

fn cleanup(state: &Path) {
    let _ = std::fs::remove_dir_all(state.parent().unwrap());
}

fn state_json(p: &Path) -> Option<Value> {
    serde_json::from_slice(&std::fs::read(p).ok()?).ok()
}

/// A seeded state that already knows `macs`, with `outbox` waiting to send.
fn preload(p: &Path, macs: &[&str], outbox: &[&str]) {
    let known: serde_json::Map<String, Value> = macs
        .iter()
        .chain(outbox)
        .map(|m| (m.to_string(), json!({"first_recorded": 1, "ip": null, "network": null, "vlan": null})))
        .collect();
    // Queued just now: an entry over an hour old would (rightly) report alerts_stuck.
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
    let outbox: Vec<Value> = outbox.iter().map(|m| json!({"mac": m, "queued_at": now})).collect();
    let st = json!({"seeded": true, "seeded_at": 1, "known": known, "events": [], "outbox": outbox});
    std::fs::write(p, st.to_string()).unwrap();
}

fn quiet() {
    std::thread::sleep(Duration::from_millis(3500)); // three or so polls and drains
}

#[test]
fn first_run_then_new_mac_alerts_once() {
    let state = scratch("first");
    let fake = Fake::start(&[A, B], &[A]);
    let app = start(fake.port, fake.port, &state, &[]);
    wait("seeded", || state_json(&state).is_some_and(|s| s["seeded"] == true));
    quiet();
    assert!(fake.sent().is_empty(), "the first run alerts nobody");
    assert_eq!(state_json(&state).unwrap()["known"].as_object().unwrap().len(), 2);
    assert!(state_json(&state).unwrap()["events"].as_array().unwrap().is_empty());

    fake.set(|s| s.users = users_body(&[A, B, C], true));
    wait("one alert", || fake.sent().len() == 1);
    quiet();
    let sent = fake.sent();
    assert_eq!(sent.len(), 1, "alerted once");
    let (auth, m) = &sent[0];
    assert_eq!(auth, &format!("Bearer {NTFY_TOKEN}"));
    assert_eq!(m["topic"], "test-topic");
    assert!(m["title"].as_str().unwrap().contains("netalertr"));
    let text = m["message"].as_str().unwrap();
    assert!(text.contains(C) && text.contains("T\u{eb}st-D\u{e9}vice"), "{text}");
    let s = state_json(&state).unwrap();
    assert!(s["outbox"].as_array().unwrap().is_empty());
    assert!(s["events"][0]["alerted_at"].is_i64());
    app.kill();
    cleanup(&state);
}

#[test]
fn known_mac_does_not_alert() {
    let state = scratch("known");
    preload(&state, &[A, B], &[]);
    let fake = Fake::start(&[A, B], &[A]);
    let app = start(fake.port, fake.port, &state, &[]);
    wait("a good poll", || app.health().1["last_good_poll"].is_i64());
    quiet();
    assert!(fake.sent().is_empty());
    assert!(state_json(&state).unwrap()["events"].as_array().unwrap().is_empty());
    app.kill();
    cleanup(&state);
}

#[test]
fn unifi_unreachable_makes_nothing_new() {
    let state = scratch("unreach");
    preload(&state, &[A, B], &[]);
    let fake = Fake::start(&[A, B], &[A]);
    // dream refuses connections: nothing may look new
    let app = start(CLOSED, fake.port, &state, &[]);
    wait("the failure is noticed", || app.health().1["last_error"] == "network");
    quiet();
    assert!(fake.sent().is_empty());
    assert_eq!(state_json(&state).unwrap()["known"].as_object().unwrap().len(), 2);
    app.kill();
    // dream returns with the same list: still nothing new
    let app = start(fake.port, fake.port, &state, &[]);
    wait("a good poll", || app.health().1["last_good_poll"].is_i64());
    quiet();
    assert!(fake.sent().is_empty());
    assert!(state_json(&state).unwrap()["events"].as_array().unwrap().is_empty());
    app.kill();
    cleanup(&state);
}

#[test]
fn unifi_unreachable_on_first_run_stays_unseeded() {
    let state = scratch("unseeded");
    let fake = Fake::start(&[A], &[A]);
    let app = start(CLOSED, fake.port, &state, &[]);
    wait("the failure is noticed", || app.health().1["last_error"] == "network");
    quiet();
    assert!(state_json(&state).is_none_or(|s| s["seeded"] == false), "no baseline from nothing");
    assert!(fake.sent().is_empty());
    app.kill();
    cleanup(&state);
}

#[test]
fn one_endpoint_failing_changes_nothing() {
    let state = scratch("oneendpoint");
    preload(&state, &[A, B], &[]);
    let fake = Fake::start(&[A, B, C], &[A]);
    fake.set(|s| s.stas_status = Some(500));
    let app = start(fake.port, fake.port, &state, &[]);
    wait("the failure is noticed", || app.health().1["last_error"] == "http_500");
    quiet();
    assert!(fake.sent().is_empty(), "rest/user alone is not a good poll");
    assert!(!state_json(&state).unwrap()["known"].as_object().unwrap().contains_key(C));
    assert_eq!(app.health().1["last_good_poll"], Value::Null);
    fake.set(|s| s.stas_status = None);
    wait("one alert", || fake.sent().len() == 1);
    quiet();
    assert_eq!(fake.sent().len(), 1);
    app.kill();
    cleanup(&state);
}

#[test]
fn ntfy_down_then_up_delivers_exactly_once() {
    let state = scratch("ntfydown");
    preload(&state, &[A, B], &[]);
    let fake = Fake::start(&[A, B, C], &[A]);
    fake.set(|s| s.ntfy = Ntfy::Refuse);
    let app = start(fake.port, fake.port, &state, &[]);
    wait("tries and is refused", || fake.attempts() >= 2);
    assert!(fake.sent().is_empty());
    assert_eq!(state_json(&state).unwrap()["outbox"].as_array().unwrap().len(), 1, "kept on disk");
    fake.set(|s| s.ntfy = Ntfy::Up);
    wait("delivered", || fake.sent().len() == 1);
    quiet();
    assert_eq!(fake.sent().len(), 1, "exactly once");
    assert!(state_json(&state).unwrap()["outbox"].as_array().unwrap().is_empty());
    app.kill();
    cleanup(&state);
}

#[test]
fn sigkill_with_waiting_alert_delivers_once_after_restart_while_dream_is_down() {
    let state = scratch("killwaiting");
    preload(&state, &[A, B], &[]);
    let fake = Fake::start(&[A, B, C], &[A]);
    fake.set(|s| s.ntfy = Ntfy::Refuse);
    let app = start(fake.port, fake.port, &state, &[]);
    wait("saved with the alert waiting", || state_json(&state).is_some_and(|s| s["outbox"].as_array().unwrap().len() == 1));
    app.kill();
    assert!(fake.sent().is_empty());
    // restart: dream is down, ntfy is back
    fake.set(|s| s.ntfy = Ntfy::Up);
    let app = start(CLOSED, fake.port, &state, &[]);
    wait("delivered without dream", || fake.sent().len() == 1);
    quiet();
    assert_eq!(fake.sent().len(), 1);
    assert!(fake.sent()[0].1["message"].as_str().unwrap().contains(C));
    app.kill();
    cleanup(&state);
}

#[test]
fn sigkill_restart_does_not_repeat_delivered_alerts() {
    let state = scratch("killdelivered");
    // D is known but absent from the lists dream keeps returning
    preload(&state, &[A, B, D], &[]);
    let fake = Fake::start(&[A, B, C], &[A]);
    let app = start(fake.port, fake.port, &state, &[]);
    wait("delivered", || fake.sent().len() == 1);
    wait("outbox empty on disk", || state_json(&state).is_some_and(|s| s["outbox"].as_array().unwrap().is_empty()));
    let before = state_json(&state).unwrap();
    assert!(before["known"].as_object().unwrap().contains_key(D));
    assert!(before["events"][0]["alerted_at"].is_i64());
    app.kill();
    let app = start(fake.port, fake.port, &state, &[]);
    wait("a good poll", || app.health().1["last_good_poll"].is_i64());
    quiet();
    assert_eq!(fake.sent().len(), 1, "not repeated");
    let after = state_json(&state).unwrap();
    assert_eq!(after["known"], before["known"], "a device missing from the lists is kept");
    assert_eq!(after["seeded_at"], before["seeded_at"]);
    assert_eq!(after["events"], before["events"], "events and alerted_at survive the restart");
    app.kill();
    cleanup(&state);
}

#[test]
fn no_token_in_logs_or_state() {
    let state = scratch("tokens");
    let fake = Fake::start(&[A, B], &[A]);
    fake.set(|s| s.users_status = Some(401));
    let app = start(fake.port, fake.port, &state, &[]);
    wait("401 logged", || app.logs().contains("http_401"));
    // now a good baseline, then a new device that ntfy refuses
    fake.set(|s| s.users_status = None);
    wait("seeded", || state_json(&state).is_some_and(|s| s["seeded"] == true));
    fake.set(|s| {
        s.ntfy = Ntfy::Refuse;
        s.users = users_body(&[A, B, C], true);
    });
    wait("ntfy refused", || fake.attempts() >= 2);
    let _ = ureq::get(&format!("http://127.0.0.1:{}/devices", app.port)).call(); // unauthenticated
    let _ = ureq::get(&format!("http://127.0.0.1:{}/devices", app.port)).set("Authorization", &format!("Bearer {API_TOKEN}")).call();
    std::thread::sleep(Duration::from_millis(500));
    let logs = app.kill();
    assert!(!logs.is_empty(), "the service does log");
    let raw = std::fs::read_to_string(&state).unwrap();
    for marker in [UNIFI_KEY, NTFY_TOKEN, API_TOKEN, "MARK"] {
        assert!(!logs.contains(marker), "{marker} in logs: {logs}");
        assert!(!raw.contains(marker), "{marker} in state");
    }
    for client_data in ["test-device", "T\u{eb}st", "192.0.2."] {
        assert!(!logs.contains(client_data), "{client_data} in logs");
    }
    cleanup(&state);
}

#[test]
fn polls_at_start_both_paths_with_key_header() {
    let state = scratch("paths");
    let fake = Fake::start(&[A, B], &[A]);
    let app = start(fake.port, fake.port, &state, &[("POLL_SECS", "60")]);
    wait("both endpoints read", || fake.st.lock().unwrap().hits.len() >= 2);
    let hits = fake.st.lock().unwrap().hits.clone();
    for path in [USERS_PATH, STAS_PATH] {
        let h: Vec<_> = hits.iter().filter(|(p, _)| p == path).collect();
        assert_eq!(h.len(), 1, "{path} read once at start");
        assert_eq!(h[0].1.as_deref(), Some(UNIFI_KEY), "X-API-KEY on {path}");
    }
    app.kill();
    cleanup(&state);
}

#[test]
fn hanging_dream_times_out_and_changes_nothing() {
    let state = scratch("hangdream");
    preload(&state, &[A, B], &[]);
    let fake = Fake::start(&[A, B, C], &[A]);
    fake.set(|s| s.hang_dream = true);
    let app = start(fake.port, fake.port, &state, &[("HTTP_TIMEOUT_SECS", "1")]);
    wait("timeout noticed", || app.health().1["last_error"] == "timeout");
    assert!(fake.sent().is_empty());
    assert!(!state_json(&state).unwrap()["known"].as_object().unwrap().contains_key(C));
    assert_eq!(app.health().0, 200, "one failure is not yet stale");
    app.kill();
    cleanup(&state);
}

#[test]
fn hanging_ntfy_does_not_block_health() {
    let state = scratch("hangntfy");
    preload(&state, &[A, B], &[C]);
    let fake = Fake::start(&[A, B, C], &[A]);
    fake.set(|s| s.ntfy = Ntfy::Hang);
    let app = start(CLOSED, fake.port, &state, &[]);
    wait("ntfy is being waited on", || fake.attempts() >= 1);
    for _ in 0..5 {
        let t = Instant::now();
        let (code, v) = app.health();
        assert_eq!(code, 200);
        assert!(t.elapsed() < Duration::from_secs(1), "health answered slowly: {:?}", t.elapsed());
        assert_eq!(v["counts"]["outbox_size"], 1);
        std::thread::sleep(Duration::from_millis(200));
    }
    app.kill();
    cleanup(&state);
}

#[test]
fn healthcheck_flag_exits_nonzero_when_degraded() {
    let bin = env!("CARGO_BIN_EXE_netalertr");
    let check = |port: u16| {
        let o = Command::new(bin)
            .arg("--healthcheck")
            .envs([("PORT", port.to_string()), ("API_TOKEN", API_TOKEN.to_string())])
            .output()
            .unwrap();
        (o.status.code(), String::from_utf8_lossy(&o.stdout).to_string())
    };
    // nothing listening
    let (code, out) = check(CLOSED);
    assert_eq!(code, Some(1));
    assert_eq!(out.trim().lines().count(), 1, "one line: {out:?}");
    assert!(!out.contains(API_TOKEN));

    let state = scratch("hc");
    let fake = Fake::start(&[A, B], &[A]);
    let app = start(fake.port, fake.port, &state, &[]);
    wait("a good poll", || app.health().1["last_good_poll"].is_i64());
    let (code, out) = check(app.port);
    assert_eq!((code, out.trim()), (Some(0), "ok"));
    // oui goes missing on every record: degraded within a poll
    fake.set(|s| s.users = users_body(&[A, B], false));
    wait("degraded", || app.health().0 == 503);
    let (code, out) = check(app.port);
    assert_eq!(code, Some(1));
    assert_eq!(out.trim().lines().count(), 1);
    assert!(out.contains("schema_changed:oui"), "{out}");
    app.kill();
    cleanup(&state);
}

#[test]
fn new_device_still_alerts_during_schema_change() {
    let state = scratch("schema_alert");
    preload(&state, &[A, B], &[]);
    let fake = Fake::start(&[A, B], &[A]);
    // oui is empty on every record from the start
    fake.set(|s| s.users = users_body(&[A, B], false));
    let app = start(fake.port, fake.port, &state, &[]);
    wait("degraded", || app.health().0 == 503);
    fake.set(|s| s.users = users_body(&[A, B, C], false));
    wait("one alert", || fake.sent().len() == 1);
    quiet();
    assert_eq!(fake.sent().len(), 1, "alerted exactly once");
    let (code, v) = app.health();
    assert_eq!(code, 503);
    assert!(v["reasons"].as_array().unwrap().iter().any(|r| r == "schema_changed:oui"), "{v}");
    app.kill();
    cleanup(&state);
}

#[test]
fn ntfy_redirect_is_not_delivery() {
    for code in [302, 307] {
        let state = scratch(&format!("ntfyredirect{code}"));
        preload(&state, &[A, B], &[C]);
        let fake = Fake::start(&[A, B, C], &[A]);
        fake.set(|s| s.ntfy = Ntfy::Redirect(code));
        let app = start(fake.port, fake.port, &state, &[]);
        wait("tried and redirected", || fake.attempts() >= 2);
        quiet();
        assert_eq!(fake.redirect_hits(), 0, "{code}: the redirect was not followed");
        assert!(fake.sent().is_empty(), "{code}");
        let s = state_json(&state).unwrap();
        assert_eq!(s["outbox"].as_array().unwrap().len(), 1, "{code}: the entry stays on disk");
        assert!(logs_say(&app, "ntfy send failed: http_"), "{code}: {}", app.logs());
        fake.set(|s| s.ntfy = Ntfy::Up);
        wait("delivered once ntfy is back", || fake.sent().len() == 1);
        quiet();
        assert_eq!(fake.sent().len(), 1, "{code}: exactly once");
        assert!(state_json(&state).unwrap()["outbox"].as_array().unwrap().is_empty());
        app.kill();
        cleanup(&state);
    }
}

fn logs_say(app: &App, what: &str) -> bool {
    app.logs().contains(what)
}

#[test]
fn dream_redirect_fails_poll_and_does_not_follow() {
    let state = scratch("dreamredirect");
    preload(&state, &[A, B], &[]);
    let fake = Fake::start(&[A, B, C], &[A]);
    fake.set(|s| s.users_status = Some(302));
    let app = start(fake.port, fake.port, &state, &[]);
    wait("the redirect is a failed poll", || app.health().1["last_error"] == "http_302");
    fake.set(|s| {
        s.users_status = None;
        s.stas_status = Some(307);
    });
    wait("so is the other endpoint's", || app.health().1["last_error"] == "http_307");
    quiet();
    assert_eq!(fake.redirect_hits(), 0, "nothing followed, so the key went nowhere");
    assert!(fake.sent().is_empty());
    assert_eq!(app.health().1["last_good_poll"], Value::Null);
    let s = state_json(&state).unwrap();
    assert!(!s["known"].as_object().unwrap().contains_key(C));
    assert!(s["events"].as_array().unwrap().is_empty());
    app.kill();
    cleanup(&state);
}

#[test]
fn unifi_outage_and_return_in_one_process_makes_nothing_new() {
    let state = scratch("oneprocess");
    preload(&state, &[A, B], &[]);
    let fake = Fake::start(&[A, B], &[A]);
    let app = start(fake.port, fake.port, &state, &[]);
    wait("a good poll", || app.health().1["last_good_poll"].is_i64());
    let before = state_json(&state).unwrap();
    let first_good = app.health().1["last_good_poll"].as_i64().unwrap();
    // an outage: errors, then hangs
    fake.set(|s| {
        s.users_status = Some(500);
        s.stas_status = Some(500);
    });
    wait("errors noticed", || app.health().1["last_error"] == "http_500");
    fake.set(|s| {
        s.users_status = None;
        s.stas_status = None;
        s.hang_dream = true;
    });
    wait("hang noticed", || app.health().1["last_error"] == "timeout");
    // dream comes back with the same list, in the same process
    fake.set(|s| s.hang_dream = false);
    wait("recovered", || {
        let v = app.health().1;
        v["last_error"].is_null() && v["last_good_poll"].as_i64().unwrap() > first_good
    });
    quiet();
    assert!(fake.sent().is_empty());
    let after = state_json(&state).unwrap();
    assert_eq!(after["known"], before["known"]);
    assert_eq!(after["events"], before["events"]);
    assert!(after["events"].as_array().unwrap().is_empty());
    assert!(after["outbox"].as_array().unwrap().is_empty());
    app.kill();
    cleanup(&state);
}
