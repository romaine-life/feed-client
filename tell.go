package feed

// OutboxChannel is the channel a world is told on when a dispatch is queued in
// this user's outbox: the Switchyard's activity view waits on it in its world and sends
// what waits then, so no piece re-reads the outbox on a timer (kb
// ordos-no-polling-between-our-pieces). A signal no one waits for yet is kept by the
// world until the next Wait, so a dispatch queued while the view is between two sends
// is not missed.
//
// feed-client doesn't tell the world itself: it links no language, so a program past
// the fence (at-update, home-sync) can take it (ordos.md 3.1). The caller supplies the
// telling as Config.Told: a program past the fence runs the installed
// `ordos -L <world> channel wait -S feed-outbox` as a person would, and a role of the world
// signals the channel over its own connection.
const OutboxChannel = "feed-outbox"
