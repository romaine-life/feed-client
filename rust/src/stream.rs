//! The follower that reads an ntfy topic's live stream and reconnects (Go's follow.go).

use std::io::Read;
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

use netclient::{Cancel, Ended};

use crate::outbox::Error;

gojson::go_struct! {
    /// One line of ntfy's JSON stream or poll: an "open", a "keepalive", or a "message"
    /// with its id and publish time (Unix seconds).
    pub struct Message as "feed.Message" {
        pub id: String = "id" as "string",
        pub time: i64 = "time" as "int64",
        pub event: String = "event" as "string",
        pub message: String = "message" as "string",
    }
}

/// The longest line the stream takes, as Go's `bufio.Scanner` is set up: 512 KiB.
const MAX_LINE: usize = 512 * 1024;

/// One subscription to an ntfy topic's JSON stream. The callbacks run on the reading
/// thread, in the order the lines come.
#[derive(Default)]
pub struct Stream<'a> {
    /// The topic's stream, `https://<ntfy>/<topic>/json`, with any query (`since=`).
    pub url: String,
    pub token: String,
    /// Opens it; `None` is a client of one attempt with no limit on a quiet body, as Go's
    /// `http.DefaultClient` is: `silent` ends a dead stream.
    pub client: Option<netclient::Client>,
    /// How long it may go without a line before it is given up: ntfy sends a keepalive
    /// every 45 seconds.
    pub silent: Duration,
    /// Called when ntfy opens the subscription.
    pub opened: Option<Box<dyn FnMut() + 'a>>,
    /// Called for each message.
    pub message: Option<Box<dyn FnMut(Message) + 'a>>,
    /// Called for every line.
    pub heard: Option<Box<dyn FnMut() + 'a>>,
    /// Called for a line that isn't JSON (or isn't a message's JSON), with Go's error.
    pub unreadable: Option<Box<dyn FnMut(gojson::Error) + 'a>>,
}

/// Go's `http.DefaultClient` as a netclient client: one attempt, connecting bounded, the
/// answer's head and body not (ten years stands for never).
fn default_client() -> &'static netclient::Client {
    static CLIENT: OnceLock<netclient::Client> = OnceLock::new();
    CLIENT.get_or_init(|| {
        netclient::Client::new(netclient::Options {
            headers: NEVER,
            idle: NEVER,
            no_retry: true,
            ..Default::default()
        })
    })
}

const NEVER: Duration = Duration::from_secs(10 * 365 * 24 * 3600);

/// Cancels a stream once it has been silent too long; `reset` starts the wait again.
struct Silence {
    state: Arc<(Mutex<(Instant, bool)>, Condvar)>,
    limit: Duration,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Silence {
    fn start(limit: Duration, cancel: Cancel) -> Silence {
        let state = Arc::new((Mutex::new((Instant::now() + limit, false)), Condvar::new()));
        let watch = state.clone();
        let thread = std::thread::spawn(move || {
            let (lock, cv) = &*watch;
            let mut g = lock.lock().unwrap();
            loop {
                if g.1 {
                    return;
                }
                let now = Instant::now();
                if now >= g.0 {
                    cancel.cancel();
                    return;
                }
                let wait = g.0 - now;
                g = cv.wait_timeout(g, wait).unwrap().0;
            }
        });
        Silence {
            state,
            limit,
            thread: Some(thread),
        }
    }
    fn reset(&self) {
        self.state.0.lock().unwrap().0 = Instant::now() + self.limit;
    }
}

impl Drop for Silence {
    fn drop(&mut self) {
        self.state.0.lock().unwrap().1 = true;
        self.state.1.notify_all();
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

impl Stream<'_> {
    /// Reads the stream until it ends, and says why it ended: it always ends with an
    /// error, `parent`'s ending included. Go's `Stream.Read`.
    pub fn read(&mut self, parent: &Cancel) -> Error {
        let ctx = parent.child();
        let req = netclient::Request::get(&self.url)
            .header("Authorization", &format!("Bearer {}", self.token))
            .cancel_on(&ctx);
        let silence = Silence::start(self.silent, ctx.clone());
        let client = self.client.as_ref().unwrap_or_else(|| default_client());
        let resp = match client.send(req) {
            Ok(resp) => resp,
            // The silence ran out before ntfy answered: that is ntfy saying nothing too,
            // however long the connection took.
            Err(_) if parent.ended().is_none() && ctx.ended().is_some() => {
                return self.said_nothing();
            }
            Err(err) => return Error::new(err.to_string()),
        };
        if resp.status() != 200 {
            return Error::new(format!("answered {}", resp.status_line()));
        }
        let mut body = resp.into_body();
        let failed = self.scan(&mut body, &silence);
        drop(body);
        drop(silence);
        if let Some(err) = failed {
            let canceled = ctx.ended() == Some(Ended::Canceled) && err == "context canceled";
            if !canceled {
                return Error::new(err);
            }
        }
        if parent.ended().is_none() && ctx.ended().is_some() {
            return self.said_nothing();
        }
        if let Some(why) = parent.ended() {
            return Error::new(why.to_string());
        }
        Error::new("ntfy closed the connection")
    }

    fn said_nothing(&self) -> Error {
        Error::new(format!(
            "ntfy said nothing for {}",
            gotime::Duration(self.silent.as_nanos().min(i64::MAX as u128) as i64)
        ))
    }

    /// Go's `bufio.Scanner` with `ScanLines` over the body: each line, its `\r` dropped,
    /// and a last line without a newline once the body ends or fails; a line that fills
    /// 512 KiB unfinished stops it. Says how a read failed, if one did.
    fn scan(&mut self, body: &mut impl Read, silence: &Silence) -> Option<String> {
        let mut pending: Vec<u8> = Vec::new();
        let mut chunk = vec![0u8; 64 * 1024];
        let mut failed: Option<String> = None;
        let mut ended = false;
        loop {
            let mut start = 0;
            while let Some(i) = pending[start..].iter().position(|&c| c == b'\n') {
                let line = drop_cr(&pending[start..start + i]).to_vec();
                start += i + 1;
                self.line(&line, silence);
            }
            pending.drain(..start);
            if ended || failed.is_some() {
                if !pending.is_empty() {
                    let line = drop_cr(&pending).to_vec();
                    self.line(&line, silence);
                }
                return failed;
            }
            if pending.len() >= MAX_LINE {
                return Some("bufio.Scanner: token too long".to_string());
            }
            let room = (MAX_LINE - pending.len()).min(chunk.len());
            match body.read(&mut chunk[..room]) {
                Ok(0) => ended = true,
                Ok(n) => pending.extend_from_slice(&chunk[..n]),
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {}
                Err(err) => failed = Some(err.to_string()),
            }
        }
    }

    fn line(&mut self, line: &[u8], silence: &Silence) {
        silence.reset();
        if let Some(heard) = &mut self.heard {
            heard();
        }
        let m = match gojson::unmarshal::<Message>(line) {
            Ok(m) => m,
            Err(err) => {
                if let Some(unreadable) = &mut self.unreadable {
                    unreadable(err);
                }
                return;
            }
        };
        match m.event.as_str() {
            "open" => {
                if let Some(opened) = &mut self.opened {
                    opened();
                }
            }
            "message" => {
                if let Some(message) = &mut self.message {
                    message(m);
                }
            }
            _ => {}
        }
    }
}

fn drop_cr(line: &[u8]) -> &[u8] {
    line.strip_suffix(b"\r").unwrap_or(line)
}

/// Runs `connect` until `cancel` ends, reconnecting after each failure with a pause that
/// starts at a second and doubles up to `retry_most`; a connection that lasted longer than
/// `retry_most` starts the pause over. `failed` hears each connection's error. Go's
/// `Follow`; `now` is its clock.
pub fn follow<E>(
    cancel: &Cancel,
    now: impl Fn() -> gotime::Time,
    retry_most: Duration,
    mut connect: impl FnMut(&Cancel) -> E,
    mut failed: impl FnMut(E),
) {
    let most = gotime::Duration(retry_most.as_nanos().min(i64::MAX as u128) as i64);
    let mut pause = Duration::from_secs(1);
    while cancel.ended().is_none() {
        let started = now();
        let err = connect(cancel);
        if cancel.ended().is_some() {
            return;
        }
        failed(err);
        if now().sub(&started).0 > most.0 {
            pause = Duration::from_secs(1);
        }
        let _ = cancel.sleep(pause);
        pause = (pause * 2).min(retry_most);
    }
}
