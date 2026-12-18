// What the package's files share, and what its tests reach past the header for.
#ifndef FEED_INTERNAL_H
#define FEED_INTERNAL_H

#include "feed.h"
#include "gotext.h"
#include "platform/file.h"

// A str as printf's "%.*s" takes it.
#define FEED_S(s) (int)(s).len, (s).ptr

// The most one feed_flush sends, so a backlog can't hold up its caller.
#define FEED_SEND_LIMIT 20

// The outbox file: the dispatches waiting, and when each ID was last queued (Go's pendingEvents).
// Go writes a nil queue as null, so the queue is none until a dispatch is first queued.
#define FEED_PENDING(X)                                                                                                \
    X(opt(list(record(feed_event))), queue, "queue")                                                                   \
    X(opt(map(i64)), seen, "seen")
DECL_RECORD(feed_pending, FEED_PENDING);

// Copies an event, every string its own.
void feed_event_copy(const struct feed_event *from, struct feed_event *to);

// feed_event_canonical for an event whose time is already set.
void feed_event_canonical_at_time(struct feed_event *e);

// A queue left behind, in words: its size and its oldest dispatch's age at now_ns (Unix
// nanoseconds). Appended to out.
void feed_waiting(const struct feed_event *queue, size_t count, int64_t now_ns, struct buf *out);

// An age of ns nanoseconds in words, appended to out.
void feed_elapsed(int64_t ns, struct buf *out);

// The outbox's lock, held until feed_unlock_outbox: an exclusive lock on dir/outbox.lock, the one
// the Go package takes, so a Go and a C producer on one outbox wait for each other.
STATUS enum status feed_lock_outbox(str dir, struct platform_file *lock, struct error *err);
void feed_unlock_outbox(struct platform_file *lock);

// A call to ntfy through the door (doors.h), whose URL is given whole: to ntfy, or to a test's stand-in on loopback.
// Any other address is refused.
STATUS enum status feed_ntfy_send(struct netclient_client *c, const struct netclient_request *req,
                                  struct netclient_response **out, struct netclient_error *err);

#endif
