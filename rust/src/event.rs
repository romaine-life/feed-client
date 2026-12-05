//! The at.activity/v1 dispatch and its vocabulary (Go's event.go and schema.go).

use std::collections::BTreeMap;
use std::fmt;
use std::sync::LazyLock;

use sha2::{Digest, Sha256};

use gostrings::strconv::quote;
use gostrings::strings::to_upper;

/// How long a dispatch is kept: ntfy's cache, the outbox's memory of what it sent, and
/// the Switchyard's archive.
pub const KEEP_DAYS: i64 = 30;

/// Names the dispatch format. Adding an action or subject type keeps v1; changing what a
/// field means is a new version.
pub const SCHEMA: &str = "at.activity/v1";

fn is_empty(s: &str) -> bool {
    s.is_empty()
}

fn is_zero(n: &i64) -> bool {
    *n == 0
}

gojson::go_struct! {
    /// What a dispatch is about.
    pub struct Subject as "feed.Subject" {
        pub r#type: String = "type" as "string",
        pub name: String = "name" as "string",
    }
}

gojson::go_struct! {
    /// One at.activity/v1 dispatch, written as Go writes it (the optional fields left out
    /// when empty).
    pub struct Event as "feed.Event" {
        pub schema: String = "schema" as "string",
        pub id: String = "id" as "string",
        pub time: i64 = "time" as "int64",
        pub source: String = "source" as "string",
        pub action: String = "action" as "string",
        pub subject: Subject = "subject" as "feed.Subject",
        #[serde(skip_serializing_if = "is_empty")]
        pub key: String = "key" as "string",
        #[serde(skip_serializing_if = "is_empty")]
        pub from: String = "from" as "string",
        #[serde(skip_serializing_if = "is_empty")]
        pub to: String = "to" as "string",
        #[serde(skip_serializing_if = "is_empty")]
        pub reason: String = "reason" as "string",
        #[serde(skip_serializing_if = "is_empty")]
        pub actor: String = "actor" as "string",
        #[serde(skip_serializing_if = "is_empty")]
        pub url: String = "url" as "string",
        #[serde(skip_serializing_if = "is_empty")]
        pub machine: String = "machine" as "string",
        #[serde(skip_serializing_if = "is_empty")]
        pub resource: String = "resource" as "string",
        #[serde(skip_serializing_if = "Option::is_none")]
        pub closed: Option<bool> = "closed" as "*bool",
        #[serde(skip_serializing_if = "is_zero")]
        pub revision: i64 = "revision" as "int",
    }
}

/// An action: its badge and the phrase its sentence is built from (`{s}` is the subject).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Action {
    pub badge: &'static str,
    pub phrase: &'static str,
}

/// The whole action vocabulary. Producers send the key.
pub static ACTIONS: LazyLock<BTreeMap<&'static str, Action>> = LazyLock::new(|| {
    [
        ("created", "[+] CREATED", "Created {s}"),
        ("updated", "[>] UPDATED", "Updated {s}"),
        ("closed", "[x] CLOSED", "Closed {s}"),
        ("reopened", "[<] REOPENED", "Reopened {s}"),
        ("opened", "[+] OPENED", "Opened {s}"),
        ("pushed", "[>] PUSHED", "Pushed new commits to {s}"),
        ("edited", "[>] EDITED", "Edited {s}"),
        ("merged", "[Y] MERGED", "Merged {s}"),
        ("published", "[^] PUBLISHED", "Published {s}"),
        ("installed", "[+] INSTALLED", "Installed {s}"),
        ("upgraded", "[^] UPGRADED", "Upgraded {s}"),
        ("removed", "[-] REMOVED", "Removed {s}"),
        ("registered", "[>] REGISTERED", "Registered {s}"),
        ("set", "[>] SET", "Set {s}"),
        ("started", "[>] STARTED", "Started {s}"),
        ("stopped", "[-] STOPPED", "Stopped {s}"),
        ("restarted", "[>] RESTARTED", "Restarted {s}"),
        ("cloned", "[+] CLONED", "Cloned {s}"),
        ("pulled", "[v] PULLED", "Pulled new commits into {s}"),
        ("waiting", "[~] WAITING", "{s} is waiting"),
        ("failed", "[!] FAILED", "{s} failed"),
        ("recovered", "[o] RECOVERED", "{s} recovered"),
        ("proven", "[o] PROVEN", "{s} proved its boot"),
        ("added", "[+] ADDED", "Added {s}"),
        ("mapped", "[>] MAPPED", "Mapped {s}"),
        ("moved", "[>] MOVED", "Moved {s}"),
        ("cleared", "[o] CLEARED", "{s} cleared its waiting work"),
        ("applied", "[o] APPLIED", "Applied {s}"),
    ]
    .into_iter()
    .map(|(k, badge, phrase)| (k, Action { badge, phrase }))
    .collect()
});

/// Each subject type and the noun written before its name.
pub static SUBJECTS: LazyLock<BTreeMap<&'static str, &'static str>> = LazyLock::new(|| {
    BTreeMap::from([
        ("ticket", "ticket"),
        ("repository", "repository"),
        ("pull-request", "pull request"),
        ("release", "release"),
        ("tool", "tool"),
        ("package", "package"),
        ("scheduled-task", "scheduled task"),
        ("tmux-server", "tmux server"),
        ("environment", "environment variable"),
        ("settings", "settings"),
        ("file", "file"),
        ("checkout", "checkout"),
        ("claude-sessions", "Claude sessions"),
        ("program", "program"),
        ("service", "service"),
        ("credential", "credential"),
        ("skill", "skill"),
        ("terminal", "terminal"),
        ("group", "group"),
        ("drive", "drive"),
        ("disk", "disk"),
        ("audit-policy", "audit policy"),
        ("event-log", "event log"),
        // at-update's app execution aliases, which run an app's programs off PATH (AU-7).
        ("app-aliases", "app aliases"),
        // The world, ordos (ATT-55): at-update pushes his world's environment and moves it
        // onto a new build, and the move restarts its roles.
        ("world", "world"),
        ("role", "role"),
        ("machine", ""),
        ("dispatch", ""),
    ])
});

/// Why an event can't be read under this schema, worded as the Go's `Valid`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Invalid(pub String);

impl fmt::Display for Invalid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Invalid {}

/// Go's `clean`: control characters become spaces, and runs of white space one space,
/// none at the ends, so provider text never writes terminal escapes.
fn clean(s: &str) -> String {
    let mapped: String = s
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    mapped.split_whitespace().collect::<Vec<_>>().join(" ")
}

impl Event {
    /// Go's `Canonical`: the time now if none, the schema if none, every text field
    /// cleaned, and an ID from the event's own JSON if none.
    pub fn canonical(mut self) -> Event {
        if self.time == 0 {
            self.time = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_secs() as i64);
        }
        self.canonical_at_time()
    }

    /// `canonical` for an event whose time is already set (the comparison's).
    pub(crate) fn canonical_at_time(mut self) -> Event {
        if self.schema.is_empty() {
            self.schema = SCHEMA.to_string();
        }
        for f in [
            &mut self.source,
            &mut self.action,
            &mut self.subject.r#type,
            &mut self.subject.name,
            &mut self.key,
            &mut self.from,
            &mut self.to,
            &mut self.reason,
            &mut self.actor,
            &mut self.url,
            &mut self.machine,
            &mut self.resource,
            &mut self.id,
        ] {
            *f = clean(f);
        }
        if self.id.is_empty() {
            let b = gojson::marshal(&self).unwrap_or_default();
            let h = Sha256::digest(&b);
            self.id = h[..16].iter().map(|x| format!("{x:02x}")).collect();
        }
        self
    }

    /// Go's `Valid`: why the event can't be read under this schema, if it can't.
    pub fn valid(&self) -> Result<(), Invalid> {
        if self.schema != SCHEMA {
            return Err(Invalid(format!(
                "uses format {}; this viewer reads {SCHEMA}",
                quote(&self.schema)
            )));
        }
        if self.source.is_empty() {
            return Err(Invalid("names no source".into()));
        }
        if self.subject.name.is_empty() {
            return Err(Invalid("names no subject".into()));
        }
        if !ACTIONS.contains_key(self.action.as_str()) {
            return Err(Invalid(format!(
                "has unknown action {}",
                quote(&self.action)
            )));
        }
        if !SUBJECTS.contains_key(self.subject.r#type.as_str()) {
            return Err(Invalid(format!(
                "has unknown subject type {}",
                quote(&self.subject.r#type)
            )));
        }
        Ok(())
    }

    fn noun(&self) -> &'static str {
        SUBJECTS
            .get(self.subject.r#type.as_str())
            .copied()
            .unwrap_or("")
    }

    /// Go's `subject`: the noun, the key and the name.
    pub(crate) fn subject_text(&self) -> String {
        let mut s = format!("{} {}", self.noun(), self.key).trim().to_string();
        if !self.key.is_empty() {
            s.push(':');
        }
        format!("{s} {}", self.subject.name).trim().to_string()
    }

    /// Go's `Sentence`: the one-line account of what happened, built only from the
    /// event's fields so every source reads the same way.
    pub fn sentence(&self) -> String {
        let phrase = ACTIONS.get(self.action.as_str()).map_or("", |a| a.phrase);
        let mut s = phrase.replacen("{s}", &self.subject_text(), 1);
        if phrase.starts_with("{s}") && !self.noun().is_empty() {
            // Go upper-cases the first byte; it is the noun's, which is ASCII.
            if let Some(first) = s.get(..1) {
                s = to_upper(first) + &s[1..];
            }
        }
        if !self.from.is_empty() && !self.to.is_empty() {
            s += &format!(" from {} to {}", self.from, self.to);
        } else if !self.to.is_empty() {
            s += &format!(" to {}", self.to);
        }
        if !self.machine.is_empty()
            && !(self.subject.r#type == "machine" && self.subject.name == self.machine)
        {
            s += &format!(" on {}", self.machine);
        }
        s
    }
}

/// Go's `Badge`: an action's badge, or `[?]` and the action in capitals.
pub fn badge(action: &str) -> String {
    match ACTIONS.get(action) {
        Some(a) => a.badge.to_string(),
        None => format!("[?] {}", to_upper(action)),
    }
}

/// Go's `Vocabulary`: the actions and subject types, for docs and `activity schema`.
pub fn vocabulary() -> String {
    let mut b = format!("{SCHEMA}\n\nactions:\n");
    for (k, a) in ACTIONS.iter() {
        b += &format!("  {k:<11} {}\n", a.phrase);
    }
    b += "\nsubject types:\n";
    for k in SUBJECTS.keys() {
        b += &format!("  {k}\n");
    }
    b
}

/// Go's `IsRelease`: an activity message is Forgejo announcing a release of the repo
/// named (its name alone, without the owner: the subject is "<repo name> <tag>"). Any
/// release event but a deletion counts; a message that doesn't read as an event doesn't.
pub fn is_release(message: &str, repo: &str) -> bool {
    let Ok(e) = gojson::unmarshal::<Event>(message.as_bytes()) else {
        return false;
    };
    e.source == "forgejo"
        && e.action != "removed"
        && e.subject.r#type == "release"
        && e.subject.name.starts_with(&format!("{repo} "))
}
