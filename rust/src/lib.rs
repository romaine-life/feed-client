//! What a program needs to take part in the house's ntfy feeds, as the Go package
//! (`feed`) does it: the at.activity/v1 dispatch, its vocabulary and its rules (this
//! part); the durable outbox that publishes dispatches and the follower that reads a
//! topic's stream arrive next, each compared with the Go before it lands (ATT-90, ATT-52).
//! The Go package beside it stays until its last Go user has converted.

mod event;
mod gostr;

#[cfg(test)]
mod compare;
#[cfg(test)]
mod tests;

pub use event::{
    ACTIONS, Action, Event, Invalid, KEEP_DAYS, SCHEMA, SUBJECTS, Subject, badge, is_release,
    vocabulary,
};
