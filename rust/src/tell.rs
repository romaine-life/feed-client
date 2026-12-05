//! The channel a world is told on when a dispatch is queued (Go's tell.go).

/// The channel a world is told on when a dispatch is queued in this user's
/// outbox: the Switchyard's activity view waits on it in its world and sends what waits
/// then, so no piece re-reads the outbox on a timer (kb
/// ordos-no-polling-between-our-pieces). A signal no one waits for yet is kept by the
/// world until the next Wait, so a dispatch queued while the view is between two sends is
/// not missed.
///
/// feed-client doesn't tell the world itself: it links no language, so a program past
/// the fence can take it (ordos.md 3.1). The caller supplies the telling as
/// `Config::told`. Go's `OutboxChannel`.
pub const OUTBOX_CHANNEL: &str = "feed-outbox";

/// What tells the world that sends an outbox that a dispatch was newly queued
/// (`OUTBOX_CHANNEL`), supplied by the caller in `Config::told`. Go's `Config.Told`.
#[derive(Clone)]
pub struct Told(pub std::sync::Arc<dyn Fn() + Send + Sync>);

impl Told {
    pub fn new(tell: impl Fn() + Send + Sync + 'static) -> Told {
        Told(std::sync::Arc::new(tell))
    }
}

impl std::fmt::Debug for Told {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Told(..)")
    }
}
