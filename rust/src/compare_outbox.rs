//! The outbox and the stream side by side with the Go package (ATT-90). Go's
//! `TestCompareOutbox` and `TestCompareStream` (compare_outbox_test.go) run generated cases
//! against a raw scripted server and write each case, with every answer the Go gave, into
//! `$CMP_DIR`; these tests run the same cases through the crate against the same scripted
//! bytes and print how many they compared and every difference. `go_and_rust_share_one_outbox`
//! runs a Go producer and a Rust one on one outbox at once. With no `CMP_DIR` they return
//! at once, so `cargo test` passes over them. README.md, Testing, says how to run them.

use std::cell::RefCell;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::compare::CLOCK_SHIFT;
use crate::testserver::{After, Reply, Server, replace};
use crate::*;

fn cmp_dir() -> Option<String> {
    std::env::var("CMP_DIR").ok().filter(|d| !d.is_empty())
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

/// Go's `normalize`: the case's folder, the server's address and a temporary file's
/// random number as placeholders.
fn normalize(s: &str, dir: &str, addr: &str) -> String {
    let mut s = s.to_string();
    if !dir.is_empty() {
        s = s.replace(dir, "<dir>");
    }
    if !addr.is_empty() {
        s = s.replace(addr, "<server>");
    }
    let mut out = String::new();
    let mut rest = s.as_str();
    while let Some(i) = rest.find(".activity-") {
        out.push_str(&rest[..i + ".activity-".len()]);
        rest = &rest[i + ".activity-".len()..];
        let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
        if digits > 0 {
            out.push('N');
            rest = &rest[digits..];
        }
    }
    out + rest
}

/// The differences that are netclient's, not this crate's: netclient words these failures
/// differently from Go's `net/http`, and builds no request whose header holds a byte
/// outside ASCII, which Go sends as it is. Each is named in README.md, Testing.
fn known(go: &str, rust: &str) -> Option<&'static str> {
    let same_start = |g: &str, r: &str| {
        go.strip_suffix(g)
            .zip(rust.strip_suffix(r))
            .is_some_and(|(a, b)| a == b)
    };
    if rust.contains("net/http: invalid request: failed to parse header value") {
        return Some("netclient refuses a header value outside ASCII; Go sends its bytes");
    }
    if same_start(
        "net/http: HTTP/1.x transport connection broken: unexpected EOF",
        "EOF",
    ) {
        return Some("netclient words a connection closed after a 1xx answer as EOF");
    }
    if go.contains("net/http: HTTP/1.x transport connection broken: malformed HTTP response")
        && rust.contains("net/http: malformed HTTP response: ")
    {
        return Some("netclient words a malformed status line as hyper does");
    }
    if go.ends_with(": missing protocol scheme") && rust.ends_with(": relative URL without a base")
    {
        return Some("netclient words a URL with no scheme as the url crate does");
    }
    if go.ends_with("invalid byte in chunk length") && rust.contains("Invalid chunk size line") {
        return Some("netclient words a malformed chunk as hyper does");
    }
    None
}

/// The difference in what was sent that is netclient's: after a POST is redirected into a
/// GET, a second redirect gives the GET the POST's Content-Type again, which Go drops.
fn known_requests(go: &[String], rust: &[String]) -> Option<&'static str> {
    let dropped: Vec<String> = rust
        .iter()
        .map(|r| {
            let b = unhex(r);
            if b.starts_with(b"GET ") {
                hex(&replace(&b, b"content-type: application/json\n", b""))
            } else {
                r.clone()
            }
        })
        .collect();
    (dropped == go).then_some(
        "netclient gives a redirected POST's Content-Type to the GET a second redirect makes",
    )
}

fn recorded(path: &std::path::Path) -> String {
    match std::fs::read(path) {
        Err(_) => "-".to_string(),
        Ok(b) if b.len() > 64 * 1024 => format!("sha256:{}", hex(&Sha256::digest(&b))),
        Ok(b) => hex(&b),
    }
}

fn reply(v: &Value) -> Reply {
    Reply {
        raw: unhex(v["raw"].as_str().unwrap()),
        after: match v["after"].as_str().unwrap() {
            "hang" => After::Hang,
            "keep" => After::Keep,
            _ => After::Close,
        },
    }
}

fn set_up(path: &std::path::Path, f: &Value) {
    match f["kind"].as_str() {
        Some("dir") => std::fs::create_dir(path).unwrap(),
        Some("file") => std::fs::write(path, unhex(f["text"].as_str().unwrap_or(""))).unwrap(),
        _ => {}
    }
}

fn strings(v: &Value) -> Vec<String> {
    v.as_array()
        .map(|a| a.iter().map(|s| s.as_str().unwrap().to_string()).collect())
        .unwrap_or_default()
}

/// Shows a recorded hex text as text, for a difference.
fn shown(s: &str) -> String {
    if s == "-" || s.starts_with("sha256:") {
        return s.to_string();
    }
    String::from_utf8_lossy(&unhex(s)).into_owned()
}

#[test]
fn outbox_answers_are_gos() {
    let Some(dir) = cmp_dir() else { return };
    let cases: Vec<Value> =
        serde_json::from_slice(&std::fs::read(format!("{dir}/go-outbox.json")).unwrap()).unwrap();
    let (mut steps, mut differences) = (0, 0);
    let mut known_counts = std::collections::BTreeMap::<&str, usize>::new();
    for case in &cases {
        let name = case["name"].as_str().unwrap();
        let root = tempfile::tempdir().unwrap();
        let root_s = root.path().to_str().unwrap().to_string();
        let out = root.path().join("outbox");
        if !case["no_dir"].as_bool().unwrap_or(false) {
            std::fs::create_dir(&out).unwrap();
            set_up(&out.join("outbox.json"), &case["outbox"]);
            if case["lock_dir"].as_bool().unwrap_or(false) {
                std::fs::create_dir(out.join("outbox.lock")).unwrap();
            }
        }
        let token = root.path().join("token");
        set_up(&token, &case["token"]);
        let replies = case["replies"]
            .as_array()
            .map(|a| a.iter().map(reply).collect())
            .unwrap_or_default();
        let server = Server::replies(replies);
        let addr = server.addr().to_string();
        let logs = Arc::new(Mutex::new(Vec::<String>::new()));
        let l = logs.clone();
        let (lr, la) = (root_s.clone(), addr.clone());
        let options = if case["client"] == "retry" {
            netclient::Options {
                first_pause: Duration::from_millis(10),
                max_pause: Duration::from_millis(10),
                give_up: Duration::from_secs(5),
                log: Some(Arc::new(move |line: &str| {
                    let line = line.rfind(" in ").map_or(line, |i| &line[..i]);
                    l.lock().unwrap().push(normalize(line, &lr, &la));
                })),
                ..Default::default()
            }
        } else {
            netclient::Options {
                no_retry: true,
                ..Default::default()
            }
        };
        let c = Config {
            dir: out.to_str().unwrap().to_string(),
            url: match case["url"].as_str().unwrap() {
                "server" => server.url(),
                "server//" => format!("{}//", server.url()),
                "unreachable" => "http://127.0.0.1:1".to_string(),
                _ => "://x".to_string(),
            },
            topic: "activity".into(),
            token_file: token.to_str().unwrap().to_string(),
            http: Some(netclient::Client::new(options)),
        };
        // This case's clock reads as the Go run's did from the moment it started.
        let base = case["base"].as_i64().unwrap();
        let shift = base - gotime::Time::now().unix_nanos();
        CLOCK_SHIFT.with(|s| s.set(shift));
        for (i, (op, want)) in case["ops"]
            .as_array()
            .unwrap()
            .iter()
            .zip(case["results"].as_array().unwrap())
            .enumerate()
        {
            let events: Vec<Event> = op["events"]
                .as_array()
                .map(|a| {
                    a.iter()
                        .map(|e| gojson::unmarshal(e.to_string().as_bytes()).unwrap())
                        .collect()
                })
                .unwrap_or_default();
            let cancel = Cancel::new();
            let got = match op["op"].as_str().unwrap() {
                "enqueue" => enqueue(&c, &events),
                "flush" => flush(&cancel, &c),
                "flush_canceled" => {
                    cancel.cancel();
                    flush(&cancel, &c)
                }
                _ => publish(&cancel, &c, &events),
            };
            let err = got
                .err()
                .map(|e| normalize(&e.to_string(), &root_s, &addr))
                .unwrap_or_default();
            let outbox = recorded(&out.join("outbox.json"));
            let requests: Vec<String> = server
                .take()
                .iter()
                .map(|r| hex(&replace(r, addr.as_bytes(), b"<server>")))
                .collect();
            let log = std::mem::take(&mut *logs.lock().unwrap());
            steps += 1;
            let mut diff = Vec::new();
            let why = known(want["err"].as_str().unwrap_or(""), &err);
            let refused = why.is_some_and(|w| w.starts_with("netclient refuses"));
            if let Some(why) = why {
                *known_counts.entry(why).or_default() += 1;
            } else if err != want["err"].as_str().unwrap_or("") {
                diff.push(format!(
                    "  err go:   {:?}\n  err rust: {err:?}",
                    want["err"].as_str().unwrap_or("")
                ));
            }
            if !refused && outbox != want["outbox"].as_str().unwrap() {
                diff.push(format!(
                    "  outbox go:   {:?}\n  outbox rust: {:?}",
                    shown(want["outbox"].as_str().unwrap()),
                    shown(&outbox)
                ));
            }
            let want_requests = strings(&want["requests"]);
            let redirected = known_requests(&want_requests, &requests);
            if let (Some(why), false) = (redirected, requests == want_requests) {
                *known_counts.entry(why).or_default() += 1;
            } else if !refused && requests != want_requests {
                diff.push(format!(
                    "  requests go:   {:?}\n  requests rust: {:?}",
                    want_requests.iter().map(|r| shown(r)).collect::<Vec<_>>(),
                    requests.iter().map(|r| shown(r)).collect::<Vec<_>>()
                ));
            }
            if log != strings(&want["log"]) {
                diff.push(format!(
                    "  log go:   {:?}\n  log rust: {log:?}",
                    strings(&want["log"])
                ));
            }
            if !diff.is_empty() {
                differences += 1;
                println!(
                    "DIFF {name} step {i} ({})\n{}",
                    op["op"].as_str().unwrap(),
                    diff.join("\n")
                );
            }
        }
        CLOCK_SHIFT.with(|s| s.set(0));
    }
    println!(
        "outbox: {} cases, {steps} steps, {differences} differences",
        cases.len()
    );
    for (why, n) in &known_counts {
        println!("  known, {n} steps: {why}");
    }
    assert_eq!(differences, 0);
}

#[test]
fn stream_answers_are_gos() {
    let Some(dir) = cmp_dir() else { return };
    let cases: Vec<Value> =
        serde_json::from_slice(&std::fs::read(format!("{dir}/go-stream.json")).unwrap()).unwrap();
    let mut differences = 0;
    let mut known_counts = std::collections::BTreeMap::<&str, usize>::new();
    for case in &cases {
        let name = case["name"].as_str().unwrap();
        let server = Server::replies(vec![reply(&case["reply"])]);
        let addr = server.addr().to_string();
        let path = case["path"].as_str().unwrap();
        let url = match case["url"].as_str().unwrap() {
            "server" => format!("{}{path}", server.url()),
            "unreachable" => format!("http://127.0.0.1:1{path}"),
            _ => format!("://x{path}"),
        };
        let parent = Cancel::new();
        let cancel_at = case["cancel_at"].as_u64().unwrap_or(0) as usize;
        let heard = RefCell::new(Vec::<String>::new());
        let count = RefCell::new(0usize);
        let err = Stream {
            url,
            token: case["token"].as_str().unwrap().to_string(),
            silent: Duration::from_millis(case["silent_ms"].as_u64().unwrap()),
            opened: Some(Box::new(|| heard.borrow_mut().push("opened".into()))),
            heard: Some(Box::new(|| {
                heard.borrow_mut().push("heard".into());
                *count.borrow_mut() += 1;
                if *count.borrow() == cancel_at {
                    parent.cancel();
                }
            })),
            unreadable: Some(Box::new(|err| {
                heard.borrow_mut().push(format!("unreadable {err}"))
            })),
            message: Some(Box::new(|m| {
                let b = gojson::marshal(&m).unwrap();
                heard
                    .borrow_mut()
                    .push(format!("message {}", String::from_utf8_lossy(&b)))
            })),
            client: None,
        }
        .read(&parent);
        let err = normalize(&err.to_string(), "", &addr);
        let requests: Vec<String> = server
            .take()
            .iter()
            .map(|r| hex(&replace(r, addr.as_bytes(), b"<server>")))
            .collect();
        let mut diff = Vec::new();
        let why = known(case["err"].as_str().unwrap(), &err);
        let refused = why.is_some_and(|w| w.starts_with("netclient refuses"));
        if let Some(why) = why {
            *known_counts.entry(why).or_default() += 1;
        } else if err != case["err"].as_str().unwrap() {
            diff.push(format!(
                "  err go:   {:?}\n  err rust: {err:?}",
                case["err"].as_str().unwrap()
            ));
        }
        let heard = heard.into_inner();
        if !refused && heard != strings(&case["heard"]) {
            diff.push(format!(
                "  heard go:   {:?}\n  heard rust: {heard:?}",
                strings(&case["heard"])
            ));
        }
        let want_requests = strings(&case["requests"]);
        if !refused && requests != want_requests {
            diff.push(format!(
                "  requests go:   {:?}\n  requests rust: {:?}",
                want_requests.iter().map(|r| shown(r)).collect::<Vec<_>>(),
                requests.iter().map(|r| shown(r)).collect::<Vec<_>>()
            ));
        }
        if !diff.is_empty() {
            differences += 1;
            println!("DIFF {name}\n{}", diff.join("\n"));
        }
    }
    println!("stream: {} cases, {differences} differences", cases.len());
    for (why, n) in &known_counts {
        println!("  known, {n} cases: {why}");
    }
    assert_eq!(differences, 0);
}

/// A Go producer (`TestComparePeer`) and this one enqueue into one outbox at the same
/// time, one dispatch a call; every dispatch of both must be there once.
#[test]
fn go_and_rust_share_one_outbox() {
    let Some(_) = cmp_dir() else { return };
    const N: usize = 150;
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path().to_str().unwrap().to_string();
    let repo = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let mut go = std::process::Command::new("go")
        .args(["test", "-count=1", "-run", "^TestComparePeer$", "."])
        .current_dir(&repo)
        .env("CMP_PEER_DIR", &d)
        .env("CMP_PEER_N", N.to_string())
        .spawn()
        .unwrap();
    while !dir.path().join("go-ready").exists() {
        std::thread::sleep(Duration::from_millis(5));
    }
    std::fs::write(dir.path().join("start"), "").unwrap();
    let c = Config {
        dir: d.clone(),
        ..Default::default()
    };
    for i in 0..N {
        let e = Event {
            schema: SCHEMA.into(),
            id: format!("rust-{i}"),
            time: gotime::Time::now().unix_secs(),
            source: "rust".into(),
            action: "added".into(),
            subject: Subject {
                r#type: "file".into(),
                name: "peer".into(),
            },
            ..Event::default()
        };
        enqueue(&c, &[e]).unwrap();
    }
    assert!(go.wait().unwrap().success(), "the Go producer failed");
    let b = std::fs::read(dir.path().join("outbox.json")).unwrap();
    let p: crate::outbox::Pending = gojson::unmarshal(&b).unwrap();
    let mut ids: Vec<String> = p.queue.unwrap().into_iter().map(|e| e.id).collect();
    let interleaved = ids
        .windows(2)
        .filter(|w| w[0].starts_with("go-") != w[1].starts_with("go-"))
        .count();
    ids.sort();
    ids.dedup();
    println!(
        "shared outbox: {} dispatches from two producers, {interleaved} changes of producer in the queue",
        ids.len()
    );
    assert_eq!(ids.len(), 2 * N);
    assert_eq!(p.seen.unwrap().len(), 2 * N);
}
