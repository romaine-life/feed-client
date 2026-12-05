//! The durable outbox that publishes dispatches to an ntfy topic (Go's outbox.go and
//! lock_*.go): `enqueue` acknowledges only a durable local write, `flush` removes a
//! dispatch only after ntfy acknowledges it, and `publish` does both. Every failure is
//! worded as the Go's, file errors as Go's os package words them.

use std::collections::BTreeMap;
use std::fmt;
use std::io::{self, Read, Write};

use gopath as filepath;
use netclient::Cancel;

use crate::event::{Event, KEEP_DAYS};

/// The most an outbox holds unsent, and the most the Switchyard keeps.
pub const MAX_EVENTS: usize = 10000;

/// The most one `flush` sends, so a backlog can't hold up its caller.
pub(crate) const SEND_LIMIT: usize = 20;

/// Where a program's dispatches wait and where they go: `dir` holds the outbox, published
/// to `url`'s `topic` with the ntfy token in `token_file`.
#[derive(Clone, Debug, Default)]
pub struct Config {
    pub dir: String,
    pub url: String,
    pub topic: String,
    pub token_file: String,
    /// Delivers the outbox; `None` is netclient's shared client, which writes its retries
    /// to stderr.
    pub http: Option<netclient::Client>,
    /// Tells the world that sends this outbox that a dispatch was newly queued
    /// (`OUTBOX_CHANNEL`); `None` tells none, and the dispatch waits for that world's next
    /// send. `enqueue` calls it once the dispatch is durable and the outbox's lock is let
    /// go; it answers nothing, since the write is the acknowledgement.
    pub told: Option<crate::Told>,
}

/// A failure of the outbox or the stream, worded as the Go package's error is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Error(String);

impl Error {
    pub(crate) fn new(text: impl Into<String>) -> Error {
        Error(text.into())
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Error {}

impl From<io::Error> for Error {
    fn from(err: io::Error) -> Error {
        Error(goos::text(&err))
    }
}

gojson::go_struct! {
    /// The outbox file: the dispatches waiting, and when each ID was last queued.
    pub(crate) struct Pending as "feed.pendingEvents" {
        pub queue: Option<Vec<Event>> = "queue" as "[]feed.Event",
        pub seen: Option<BTreeMap<String, i64>> = "seen" as "map[string]int64",
    }
}

impl Pending {
    fn queue(&self) -> &[Event] {
        self.queue.as_deref().unwrap_or_default()
    }
}

/// The time now; the comparison with Go sets its clock to the Go run's.
pub(crate) fn now() -> gotime::Time {
    #[cfg(test)]
    {
        let shift = crate::compare::CLOCK_SHIFT.with(|s| s.get());
        if shift != 0 {
            return gotime::Time::now().add(gotime::Duration(shift));
        }
    }
    gotime::Time::now()
}

fn outbox_path(c: &Config) -> String {
    filepath::join(&[&c.dir, "outbox.json"])
}

fn read_outbox(c: &Config) -> Result<Pending, Error> {
    let mut s = Pending {
        queue: None,
        seen: Some(BTreeMap::new()),
    };
    let b = match goos::read_file(&outbox_path(c)) {
        Ok(b) => b,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(s),
        Err(err) => return Err(err.into()),
    };
    if let Err(err) = gojson::unmarshal_into(&b, &mut s) {
        return Err(Error(format!("activity outbox: {err}")));
    }
    if s.seen.is_none() {
        s.seen = Some(BTreeMap::new());
    }
    Ok(s)
}

fn save_outbox(c: &Config, s: &Pending) -> Result<(), Error> {
    let b = gojson::marshal(s).map_err(|e| Error(e.to_string()))?;
    write_atomic(&outbox_path(c), &b).map_err(Error::from)
}

/// Keeps `events` in the outbox, each once: acknowledges only a durable local write, so a
/// producer can commit its own cursor without confusing a network outage with a lost
/// event. Once a dispatch is newly queued, `c.told` says so, after the lock is let go, so
/// the view that sends it hears at once. Go's `Enqueue`.
pub fn enqueue(c: &Config, events: &[Event]) -> Result<(), Error> {
    let queued = enqueue_locked(c, events)?;
    if let (true, Some(told)) = (queued, &c.told) {
        (told.0)();
    }
    Ok(())
}

/// Keeps `events` under the outbox's lock, saying whether any was newly queued.
fn enqueue_locked(c: &Config, events: &[Event]) -> Result<bool, Error> {
    let _lock = lock_outbox(&c.dir)?;
    let mut s = read_outbox(c)?;
    let cutoff = now()
        .add(gotime::Duration(-KEEP_DAYS * 24 * gotime::Duration::HOUR.0))
        .unix_secs();
    let seen = s.seen.get_or_insert_with(BTreeMap::new);
    seen.retain(|_, at| *at >= cutoff);
    let mut queued = false;
    for e in events {
        let e = e.clone().canonical();
        if seen.contains_key(&e.id) {
            continue;
        }
        let queue = s.queue.get_or_insert_with(Vec::new);
        if queue.len() >= MAX_EVENTS {
            return Err(Error(format!(
                "activity outbox has {MAX_EVENTS} pending events; delivery needs attention"
            )));
        }
        seen.insert(e.id.clone(), e.time);
        queue.push(e);
        queued = true;
    }
    save_outbox(c, &s)?;
    Ok(queued)
}

/// Sends what waits in the outbox, at most 20 a run, removing each only after ntfy
/// acknowledges it; stable event IDs deduplicate a request whose answer was lost after
/// the server took it. When dispatches stay queued, the error says how many and how old
/// the oldest is. Go's `Flush`; `cancel` is its context.
pub fn flush(cancel: &Cancel, c: &Config) -> Result<(), Error> {
    let _lock = lock_outbox(&c.dir)?;
    let mut s = read_outbox(c)?;
    if s.queue().is_empty() {
        return Ok(());
    }
    let mut result = send(cancel, c, &mut s);
    if result.is_ok() && !s.queue().is_empty() {
        result = Err(Error(format!(
            "sent {SEND_LIMIT} this run, the most one run sends"
        )));
    }
    match result {
        Err(err) if !s.queue().is_empty() => {
            Err(Error(format!("{}: {err}", waiting(s.queue(), &now()))))
        }
        other => other,
    }
}

/// The body ntfy's publish takes: Go's `map[string]any`, so its keys sorted.
#[derive(serde::Serialize)]
struct Publication<'a> {
    message: &'a str,
    priority: i64,
    title: &'a str,
    topic: &'a str,
}

fn send(cancel: &Cancel, c: &Config, s: &mut Pending) -> Result<(), Error> {
    let token = goos::read_file(&c.token_file)
        .map_err(|err| Error(format!("activity sign-in: {}", goos::text(&err))))?;
    let token = go_trim_space(&token);
    if token.is_empty() {
        return Err(Error::new("activity sign-in is missing"));
    }
    let token = String::from_utf8_lossy(token).into_owned();
    let client = c.http.as_ref().unwrap_or_else(|| netclient::client());
    let url = format!("{}/", c.url.trim_end_matches('/'));
    for _ in 0..SEND_LIMIT {
        let Some(first) = s.queue().first() else {
            break;
        };
        let message = gojson::marshal(first).map_err(|e| Error(e.to_string()))?;
        let message = String::from_utf8_lossy(&message);
        let body = gojson::marshal(&Publication {
            message: &message,
            priority: 1,
            title: "ecosystem activity",
            topic: &c.topic,
        })
        .map_err(|e| Error(e.to_string()))?;
        let req = netclient::Request::new("POST", &url)
            .header("Authorization", &format!("Bearer {token}"))
            .header("Content-Type", "application/json")
            .body(body)
            .cancel_on(cancel)
            // A repeat after a lost answer is dropped by its event ID, so it is safe to resend.
            .idempotent();
        let mut resp = client.send(req).map_err(|e| Error(e.to_string()))?;
        let read = io::copy(&mut resp.body().take(1024 * 1024), &mut io::sink());
        let status = resp.status();
        let status_line = resp.status_line().to_string();
        drop(resp);
        if !(200..300).contains(&status) {
            return Err(Error(format!("ntfy answered {status_line}")));
        }
        read.map_err(|e| Error(goos::text(&e)))?;
        if let Some(queue) = &mut s.queue {
            queue.remove(0);
        }
        save_outbox(c, s)?;
    }
    Ok(())
}

/// Go's `strings.TrimSpace` over bytes: white space as Unicode has it off both ends, a
/// byte that isn't UTF-8 kept.
fn go_trim_space(b: &[u8]) -> &[u8] {
    let mut start = 0;
    while start < b.len() {
        match leading_char(&b[start..]) {
            Some((c, n)) if c.is_whitespace() => start += n,
            _ => break,
        }
    }
    let mut end = b.len();
    while end > start {
        match trailing_char(&b[start..end]) {
            Some((c, n)) if c.is_whitespace() => end -= n,
            _ => break,
        }
    }
    &b[start..end]
}

fn leading_char(b: &[u8]) -> Option<(char, usize)> {
    let n = b.len().min(4);
    (1..=n).find_map(|i| {
        std::str::from_utf8(&b[..i])
            .ok()
            .and_then(|s| s.chars().next().map(|c| (c, i)))
    })
}

fn trailing_char(b: &[u8]) -> Option<(char, usize)> {
    let n = b.len().min(4);
    (1..=n).find_map(|i| {
        std::str::from_utf8(&b[b.len() - i..])
            .ok()
            .and_then(|s| s.chars().next().map(|c| (c, i)))
    })
}

/// A queue left behind, in words: its size and its oldest dispatch's age.
pub(crate) fn waiting(queue: &[Event], now: &gotime::Time) -> String {
    let oldest = queue.iter().map(|e| e.time).min().unwrap_or_default();
    let noun = if queue.len() == 1 {
        "dispatch"
    } else {
        "dispatches"
    };
    format!(
        "{} {noun}, the oldest from {} ago",
        queue.len(),
        elapsed(now.sub(&gotime::Time::unix(oldest, 0)))
    )
}

pub(crate) fn elapsed(d: gotime::Duration) -> String {
    use gotime::Duration as D;
    if d.0 < D::MINUTE.0 {
        "under a minute".to_string()
    } else if d.0 < 2 * D::MINUTE.0 {
        "1 minute".to_string()
    } else if d.0 < D::HOUR.0 {
        format!("{} minutes", d.minutes() as i64)
    } else if d.0 < 48 * D::HOUR.0 {
        format!("{:.1} hours", d.hours())
    } else {
        format!("{} days", (d.hours() / 24.0) as i64)
    }
}

/// Keeps `events` in the outbox, then sends what waits there; an event ntfy can't take now
/// goes with a later `flush`. Both errors, each on its own line, as Go's `errors.Join`.
pub fn publish(cancel: &Cancel, c: &Config, events: &[Event]) -> Result<(), Error> {
    let queued = enqueue(c, events);
    let sent = flush(cancel, c);
    match (queued, sent) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(e), Ok(())) | (Ok(()), Err(e)) => Err(e),
        (Err(a), Err(b)) => Err(Error(format!("{a}\n{b}"))),
    }
}
/// The outbox's lock, held until dropped: goos's exclusive lock on `outbox.lock`, the one
/// the Go package takes, so a Go and a Rust producer on one outbox wait for each other.
pub(crate) fn lock_outbox(dir: &str) -> Result<goos::Lock, Error> {
    goos::lock_file(&filepath::join(&[dir, "outbox.lock"])).map_err(Error::from)
}

/// Writes `b` to a new file beside `path` and renames it over `path`, so a reader sees the
/// old outbox or the new one, never part of one.
fn write_atomic(path: &str, b: &[u8]) -> io::Result<()> {
    let mut f = goos::create_temp(&filepath::dir(path), ".activity-*")?;
    let name = f.name().to_string();
    let written = f.write_all(b).and_then(|()| f.sync());
    drop(f);
    let result = written.and_then(|()| goos::rename(&name, path));
    let _ = std::fs::remove_file(&name);
    result
}
