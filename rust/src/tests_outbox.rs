//! The Go package's outbox_test.go and follow_test.go, carried over, and the parts the Go
//! tests leave to the comparison: canonical's clock and the lock's exclusion.

use std::cell::RefCell;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use crate::outbox::{SEND_LIMIT, waiting};
use crate::testserver::{After, Reply, Server};
use crate::*;

fn test_config(dir: &tempfile::TempDir) -> Config {
    let token = dir.path().join("token");
    std::fs::write(&token, "test-token").unwrap();
    Config {
        dir: dir.path().to_str().unwrap().to_string(),
        url: "http://127.0.0.1:1".into(),
        topic: "activity".into(),
        token_file: token.to_str().unwrap().to_string(),
        http: Some(netclient::Client::new(netclient::Options {
            no_retry: true,
            ..Default::default()
        })),
        told: None,
    }
}

fn unix_now() -> i64 {
    gotime::Time::now().unix_secs()
}

fn example_event(id: &str) -> Event {
    Event {
        schema: SCHEMA.into(),
        id: id.into(),
        time: unix_now(),
        source: "forgejo".into(),
        action: "opened".into(),
        subject: Subject {
            r#type: "pull-request".into(),
            name: "A real event".into(),
        },
        key: "repo #1".into(),
        ..Event::default()
    }
}

fn queued(c: &Config) -> Vec<Event> {
    let b = std::fs::read(std::path::Path::new(&c.dir).join("outbox.json")).unwrap();
    let p: crate::outbox::Pending = gojson::unmarshal(&b).unwrap();
    p.queue.unwrap_or_default()
}

#[test]
fn retries_without_losing_or_inventing_events() {
    let received = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let r = received.clone();
    let server = Server::script(move |n, req| {
        assert!(
            req.contains("authorization: Bearer test-token"),
            "missing source authentication"
        );
        let body = &req[req.find("\n\n").unwrap() + 2..];
        let p: serde_json::Value = serde_json::from_str(body).unwrap();
        let e: Event = gojson::unmarshal(p["message"].as_str().unwrap().as_bytes()).unwrap();
        r.lock().unwrap().push(e.id);
        if n == 0 {
            Reply::http("503 Service Unavailable", "offline\n")
        } else {
            Reply::http("200 OK", r#"{"id":"accepted"}"#)
        }
    });
    let dir = tempfile::tempdir().unwrap();
    let mut c = test_config(&dir);
    c.url = server.url();
    let cancel = Cancel::new();
    let e = example_event("stable");
    enqueue(&c, std::slice::from_ref(&e)).unwrap();
    assert!(
        flush(&cancel, &c).is_err(),
        "failed delivery must be reported"
    );
    assert_eq!(queued(&c).len(), 1);
    enqueue(&c, std::slice::from_ref(&e)).unwrap();
    flush(&cancel, &c).unwrap();
    assert!(queued(&c).is_empty(), "acknowledged event stayed queued");
    assert_eq!(*received.lock().unwrap(), ["stable", "stable"]);
}

#[test]
fn concurrent_producers_share_one_outbox() {
    let dir = tempfile::tempdir().unwrap();
    let c = test_config(&dir);
    std::thread::scope(|s| {
        for i in 0..12 {
            let c = &c;
            s.spawn(move || enqueue(c, &[example_event(&i.to_string())]).unwrap());
        }
    });
    assert_eq!(queued(&c).len(), 12);
}

#[test]
fn saturated_outbox_still_drains_when_a_producer_cannot_enqueue() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = test_config(&dir);
    let server = Server::script(|_, _| Reply::http("200 OK", ""));
    c.url = server.url();
    let events: Vec<Event> = (0..MAX_EVENTS)
        .map(|i| example_event(&i.to_string()))
        .collect();
    enqueue(&c, &events).unwrap();
    assert!(
        publish(&Cancel::new(), &c, &[example_event("next")]).is_err(),
        "full queue acknowledged a rejected event"
    );
    assert_eq!(
        queued(&c).len(),
        MAX_EVENTS - 20,
        "a full queue stopped draining"
    );
    enqueue(&c, &[example_event("next")])
        .expect("producer could not retry after delivery freed space");
}

// The waiting item says how much is stuck and since when (AHT-83).
#[test]
fn flush_names_what_is_waiting() {
    let server = Server::script(|_, _| Reply::http("503 Service Unavailable", "offline\n"));
    let dir = tempfile::tempdir().unwrap();
    let mut c = test_config(&dir);
    c.url = server.url();
    let events: Vec<Event> = [(3 * 60 + 42) * 60, 60, 0]
        .iter()
        .enumerate()
        .map(|(i, ago)| Event {
            time: unix_now() - ago,
            ..example_event(&format!("e{i}"))
        })
        .collect();
    enqueue(&c, &events).unwrap();
    let err = flush(&Cancel::new(), &c).unwrap_err().to_string();
    assert!(
        err.starts_with("3 dispatches, the oldest from 3.7 hours ago: ntfy answered 503"),
        "{err}"
    );
}

// A backlog larger than one run sends is still reported, not left silent.
#[test]
fn flush_reports_a_backlog_it_could_not_finish() {
    let server = Server::script(|_, _| Reply::http("200 OK", r#"{"id":"accepted"}"#));
    let dir = tempfile::tempdir().unwrap();
    let mut c = test_config(&dir);
    c.url = server.url();
    let events: Vec<Event> = (0..SEND_LIMIT + 2)
        .map(|i| Event {
            time: unix_now() - 90,
            ..example_event(&format!("e{i}"))
        })
        .collect();
    enqueue(&c, &events).unwrap();
    assert_eq!(
        flush(&Cancel::new(), &c).unwrap_err().to_string(),
        "2 dispatches, the oldest from 1 minute ago: sent 20 this run, the most one run sends"
    );
    flush(&Cancel::new(), &c).expect("a drained outbox reported");
}

#[test]
fn waiting_ages() {
    let now = gotime::Time::unix(1_000_000, 0);
    for (ago, want) in [
        (0, "1 dispatch, the oldest from under a minute ago"),
        (5 * 60, "1 dispatch, the oldest from 5 minutes ago"),
        (72 * 3600, "1 dispatch, the oldest from 3 days ago"),
    ] {
        let e = Event {
            time: 1_000_000 - ago,
            ..Event::default()
        };
        assert_eq!(waiting(&[e], &now), want, "{ago}");
    }
}

#[test]
fn stream_hands_on_open_and_messages_then_says_why_it_ended() {
    let server = Server::script(|_, req| {
        if !req.contains("authorization: Bearer secret\n") {
            return Reply::http("401 Unauthorized", "no\n");
        }
        let body = concat!(
            "{\"event\":\"open\"}\n",
            "not json\n",
            "{\"event\":\"keepalive\"}\n",
            "{\"id\":\"m1\",\"time\":5,\"event\":\"message\",\"message\":\"hello\"}\n"
        );
        Reply::http("200 OK", body)
    });
    let (opened, heard, unreadable) = (RefCell::new(0), RefCell::new(0), RefCell::new(0));
    let got = RefCell::new(Vec::new());
    let err = Stream {
        url: server.url(),
        token: "secret".into(),
        silent: Duration::from_secs(60),
        opened: Some(Box::new(|| *opened.borrow_mut() += 1)),
        heard: Some(Box::new(|| *heard.borrow_mut() += 1)),
        unreadable: Some(Box::new(|_| *unreadable.borrow_mut() += 1)),
        message: Some(Box::new(|m| got.borrow_mut().push(m))),
        ..Default::default()
    }
    .read(&Cancel::new());
    assert_eq!(err.to_string(), "ntfy closed the connection");
    assert_eq!(
        (*opened.borrow(), *heard.borrow(), *unreadable.borrow()),
        (1, 4, 1)
    );
    assert_eq!(
        *got.borrow(),
        [Message {
            id: "m1".into(),
            time: 5,
            event: "message".into(),
            message: "hello".into()
        }]
    );
    let err = Stream {
        url: server.url(),
        token: "wrong".into(),
        silent: Duration::from_secs(60),
        ..Default::default()
    }
    .read(&Cancel::new());
    assert!(
        err.to_string().contains("401"),
        "a refused sign-in ended with {err}"
    );
}

/// The silence counts from the request, so on a busy runner it may run out while the
/// connection is still being made (ix/ix run 426): either way it ends the same.
#[test]
fn stream_gives_up_on_silence() {
    let server = Server::script(|_, _| Reply {
        raw:
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n11\r\n{\"event\":\"open\"}\n\r\n"
                .to_vec(),
        after: After::Hang,
    });
    let err = Stream {
        url: server.url(),
        silent: Duration::from_millis(50),
        ..Default::default()
    }
    .read(&Cancel::new());
    assert_eq!(err.to_string(), "ntfy said nothing for 50ms");
}

#[test]
fn follow_reconnects_until_its_context_ends() {
    let cancel = Cancel::new();
    let calls = AtomicUsize::new(0);
    let mut failures = Vec::new();
    follow(
        &cancel,
        gotime::Time::now,
        Duration::from_millis(10),
        |_| {
            if calls.fetch_add(1, Ordering::SeqCst) + 1 == 3 {
                cancel.cancel();
                return "context canceled".to_string();
            }
            format!("attempt {}", calls.load(Ordering::SeqCst))
        },
        |err| failures.push(err),
    );
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(failures, ["attempt 1", "attempt 2"]);
}

#[test]
fn is_release_reads_forgejos_release_dispatch() {
    let release = |action: &str, name: &str| {
        format!(
            r#"{{"schema":"at.activity/v1","source":"forgejo","action":"{action}","subject":{{"type":"release","name":"{name}"}}}}"#
        )
    };
    for (message, want) in [
        (release("published", "avatar-pack v1.2.0"), true),
        (release("updated", "avatar-pack v1.2.0"), true),
        (release("removed", "avatar-pack v1.2.0"), false),
        (release("published", "avatar-packs v1"), false),
        (release("published", "avatars v0.1.3"), false),
        (
            r#"{"schema":"at.activity/v1","source":"homesvc/nas","action":"applied","subject":{"type":"release","name":"avatar-pack v1"}}"#
                .to_string(),
            false,
        ),
        ("not json".to_string(), false),
    ] {
        assert_eq!(is_release(&message, "avatar-pack"), want, "{message}");
    }
}

// canonical's own clock: an event without a time takes the second it was made canonical,
// as Go's time.Now().Unix(), and its ID is made with that time.
#[test]
fn canonical_takes_the_time_now() {
    let e = Event {
        source: "forgejo".into(),
        action: "opened".into(),
        subject: Subject {
            r#type: "ticket".into(),
            name: "x".into(),
        },
        ..Event::default()
    };
    let before = unix_now();
    let c = e.clone().canonical();
    let after = unix_now();
    assert!(
        before <= c.time && c.time <= after,
        "{before} {} {after}",
        c.time
    );
    let at = Event { time: c.time, ..e }.canonical_at_time();
    assert_eq!(c, at);
}

// The outbox's lock keeps a second holder waiting until the first lets go.
#[test]
fn the_lock_is_exclusive() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path().to_str().unwrap().to_string();
    let held = crate::outbox::lock_outbox(&d).unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let d2 = d.clone();
    let t = std::thread::spawn(move || {
        let _l = crate::outbox::lock_outbox(&d2).unwrap();
        tx.send(()).unwrap();
    });
    assert!(
        rx.recv_timeout(Duration::from_millis(200)).is_err(),
        "the lock was taken twice"
    );
    drop(held);
    rx.recv_timeout(Duration::from_secs(10)).unwrap();
    t.join().unwrap();
}

// Queueing a dispatch calls the caller's told once it is durable; nothing newly queued
// calls it not at all (Go's TestEnqueueTellsWhatTheCallerSupplied).
#[test]
fn enqueue_tells_what_the_caller_supplied() {
    let dir = tempfile::tempdir().unwrap();
    let told = Arc::new(AtomicUsize::new(0));
    let count = told.clone();
    let c = Config {
        told: Some(Told::new(move || {
            count.fetch_add(1, Ordering::SeqCst);
        })),
        ..test_config(&dir)
    };
    enqueue(&c, &[example_event("one")]).unwrap();
    assert_eq!(told.load(Ordering::SeqCst), 1);
    assert_eq!(queued(&c).len(), 1);
    enqueue(&c, &[example_event("one")]).unwrap();
    enqueue(&c, &[]).unwrap();
    assert_eq!(told.load(Ordering::SeqCst), 1, "told for nothing new");
}
