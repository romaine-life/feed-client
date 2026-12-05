//! What a program needs to take part in the house's ntfy feeds, as the Go package
//! (`feed`) does it: the at.activity/v1 dispatch, its vocabulary and its rules
//! ([`Event`]); the durable outbox that publishes dispatches to a topic ([`Config`],
//! [`publish`]); and the follower that reads a topic's live stream and reconnects
//! ([`Stream`], [`follow`]). Each part is compared with the Go before it lands (ATT-90,
//! ATT-52); the Go package beside it stays until its last Go user has converted.

mod event;
mod outbox;
mod stream;
mod tell;

#[cfg(test)]
mod compare;
#[cfg(test)]
mod compare_outbox;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod tests_outbox;
#[cfg(test)]
mod testserver;

pub use event::{
    ACTIONS, Action, Event, Invalid, KEEP_DAYS, SCHEMA, SUBJECTS, Subject, badge, is_release,
    vocabulary,
};
pub use outbox::{Config, Error, MAX_EVENTS, enqueue, flush, publish};
pub use stream::{Message, Stream, follow};
pub use tell::{OUTBOX_CHANNEL, Told};

/// netclient's cancel, which `flush`, `publish`, `Stream::read` and `follow` take as the
/// Go takes a context.
pub use netclient::{Cancel, Ended};
