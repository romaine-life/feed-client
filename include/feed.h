// What a program needs to take part in the house's ntfy feeds, as the Go package (feed) does it:
// the at.activity/v1 dispatch, its vocabulary and its rules (struct feed_event); the durable outbox
// that publishes dispatches to a topic (struct feed_config, feed_publish); and the follower that
// reads a topic's live stream and reconnects (struct feed_stream, feed_follow). The Go package
// beside it stays until its last Go user has converted (ORD-122).
//
// A call that can fail returns a status and fills a struct error, worded as the Go package's
// error is. What a call fills is the caller's: an event is given back with
// decl_drop(&feed_event_decl, &e), a struct buf with buf_drop.
#ifndef FEED_H
#define FEED_H

#include "base.h"
#include "decl.h"
#include "netclient.h"

// ---- The dispatch

// How long a dispatch is kept: ntfy's cache, the outbox's memory of what it sent, and the
// Switchyard's archive.
#define FEED_KEEP_DAYS 30

// Names the dispatch format. Adding an action or subject type keeps v1; changing what a field
// means is a new version.
#define FEED_SCHEMA "at.activity/v1"

// What a dispatch is about.
#define FEED_SUBJECT(X)                                                                                                \
    X(string, type, "type")                                                                                            \
    X(string, name, "name")
DECL_RECORD(feed_subject, FEED_SUBJECT);

// One at.activity/v1 dispatch, written as Go writes it (the optional fields left out when empty),
// and read as Go reads it (a missing field empty, an unknown one skipped).
#define FEED_EVENT(X)                                                                                                  \
    X(string, schema, "schema")                                                                                        \
    X(string, id, "id")                                                                                                \
    X(i64, time, "time")                                                                                               \
    X(string, source, "source")                                                                                        \
    X(string, action, "action")                                                                                        \
    X(record(feed_subject), subject, "subject")                                                                        \
    X(string, key, "key", .flags = DECL_OMIT_EMPTY)                                                                    \
    X(string, from, "from", .flags = DECL_OMIT_EMPTY)                                                                  \
    X(string, to, "to", .flags = DECL_OMIT_EMPTY)                                                                      \
    X(string, reason, "reason", .flags = DECL_OMIT_EMPTY)                                                              \
    X(string, actor, "actor", .flags = DECL_OMIT_EMPTY)                                                                \
    X(string, url, "url", .flags = DECL_OMIT_EMPTY)                                                                    \
    X(string, machine, "machine", .flags = DECL_OMIT_EMPTY)                                                            \
    X(string, resource, "resource", .flags = DECL_OMIT_EMPTY)                                                          \
    X(opt(bool), closed, "closed", .flags = DECL_OMIT_EMPTY)                                                           \
    X(i64, revision, "revision", .flags = DECL_OMIT_EMPTY)
DECL_RECORD(feed_event, FEED_EVENT);

// An action: its key, which producers send, its badge, and the phrase its sentence is built from
// ("{s}" is the subject).
struct feed_action {
    const char *key;
    const char *badge;
    const char *phrase;
};

// The whole action vocabulary, by key.
extern const struct feed_action feed_actions[];
extern const size_t feed_action_count;

// Each subject type, by key, and the noun written before its name.
struct feed_subject_type {
    const char *key;
    const char *noun;
};
extern const struct feed_subject_type feed_subject_types[];
extern const size_t feed_subject_type_count;

// The action named, or nullptr.
const struct feed_action *feed_action_of(str key);
// The subject type named, or nullptr.
const struct feed_subject_type *feed_subject_type_of(str key);

// Go's Canonical: the time now if none, the schema if none, every text field cleaned (control
// characters become spaces, runs of white space one space, none at the ends, a byte that isn't
// UTF-8 U+FFFD), and an ID from the event's own JSON if none.
void feed_event_canonical(struct feed_event *e);

// Go's Valid: why the event can't be read under this schema, if it can't.
STATUS enum status feed_event_valid(const struct feed_event *e, struct error *why);

// Go's Sentence: the one-line account of what happened, built only from the event's fields so
// every source reads the same way. Appended to out.
void feed_event_sentence(const struct feed_event *e, struct buf *out);

// Go's subject: the noun, the key and the name. Appended to out.
void feed_event_subject_text(const struct feed_event *e, struct buf *out);

// Go's Badge: an action's badge, or "[?]" and the action in capitals. Appended to out.
void feed_badge(str action, struct buf *out);

// Go's Vocabulary: the actions and subject types, for docs and `activity schema`. Appended to out.
void feed_vocabulary(struct buf *out);

// Go's IsRelease: an activity message is Forgejo announcing a release of the repo named (its name
// alone, without the owner: the subject is "<repo name> <tag>"). Any release event but a deletion
// counts; a message that doesn't read as an event doesn't.
bool feed_is_release(str message, str repo);

// The event as Go's json.Marshal writes it, appended to out: its fields in order, the empty
// optional ones left out, and <, >, &, U+2028 and U+2029 escaped.
void feed_event_json(const struct feed_event *e, struct buf *out);

// ---- The outbox

// The most an outbox holds unsent, and the most the Switchyard keeps.
#define FEED_MAX_EVENTS 10000

// The channel a world is told on when a dispatch is queued in this user's outbox: the
// Switchyard's activity view waits on it in its world and sends what waits then, so no piece
// re-reads the outbox on a timer (kb ordos-no-polling-between-our-pieces). feed-client doesn't
// tell the world itself: it links no language, so a program past the fence can take it (ordos.md
// 3.1). The caller supplies the telling as feed_config's told. Go's OutboxChannel.
#define FEED_OUTBOX_CHANNEL "feed-outbox"

// What tells the world that sends an outbox that a dispatch was newly queued. Go's Config.Told.
typedef void feed_told_fn(void *ctx);

// Where a program's dispatches wait and where they go: dir holds the outbox, published to url's
// topic signed in with token: the ntfy token itself, which the caller reads where it keeps it (ix/secrets'
// home/ntfy/token, for most); white space around it is let go.
struct feed_config {
    str dir;
    str url;
    str topic;
    str token;
    // Delivers the outbox; nullptr is netclient's shared client, which writes its retries to
    // stderr.
    struct netclient_client *http;
    // Tells the world that sends this outbox that a dispatch was newly queued
    // (FEED_OUTBOX_CHANNEL); nullptr tells none, and the dispatch waits for that world's next send.
    // feed_enqueue calls it once the dispatch is durable and the outbox's lock is let go.
    feed_told_fn *told;
    void *told_ctx;
};

// Keeps the events in the outbox, each once: acknowledges only a durable local write, so a
// producer can commit its own cursor without confusing a network outage with a lost event. Once a
// dispatch is newly queued, told says so, after the lock is let go. Go's Enqueue.
STATUS enum status feed_enqueue(const struct feed_config *c, const struct feed_event *events, size_t count,
                                struct error *err);

// Sends what waits in the outbox, at most 20 a run, removing each only after ntfy acknowledges
// it; stable event IDs deduplicate a request whose answer was lost after the server took it. When
// dispatches stay queued, the error says how many and how old the oldest is. Go's Flush; cancel
// (which may be nullptr) is its context.
STATUS enum status feed_flush(struct netclient_cancel *cancel, const struct feed_config *c, struct error *err);

// Keeps the events in the outbox, then sends what waits there; an event ntfy can't take now goes
// with a later flush. Both errors, each on its own line, as Go's errors.Join. Go's Publish.
STATUS enum status feed_publish(struct netclient_cancel *cancel, const struct feed_config *c,
                                const struct feed_event *events, size_t count, struct error *err);

// ---- The follower

// One line of ntfy's JSON stream or poll: an "open", a "keepalive", or a "message" with its id and
// publish time (Unix seconds).
#define FEED_MESSAGE(X)                                                                                                \
    X(string, id, "id")                                                                                                \
    X(i64, time, "time")                                                                                               \
    X(string, event, "event")                                                                                          \
    X(string, message, "message")
DECL_RECORD(feed_message, FEED_MESSAGE);

// One subscription to an ntfy topic's JSON stream. The callbacks run on the reading thread, in the
// order the lines come, each given ctx; any may be nullptr.
struct feed_stream {
    // The topic's stream, https://<ntfy>/<topic>/json, with any query (since=).
    str url;
    str token;
    // Opens it; nullptr is a client of one attempt with no limit on a quiet body, as Go's
    // http.DefaultClient is: silent_ms ends a dead stream.
    struct netclient_client *client;
    // How long it may go without a line before it is given up: ntfy sends a keepalive every 45
    // seconds.
    uint64_t silent_ms;
    void *ctx;
    // When ntfy opens the subscription.
    void (*opened)(void *ctx);
    // For each message.
    void (*message)(void *ctx, const struct feed_message *m);
    // For every line.
    void (*heard)(void *ctx);
    // For a line that isn't JSON (or isn't a message's JSON), with decl's error.
    void (*unreadable)(void *ctx, str why);
};

// Reads the stream until it ends, and says why it ended in why: it always ends, parent's ending
// included. Go's Stream.Read; parent may be nullptr.
void feed_stream_read(const struct feed_stream *s, struct netclient_cancel *parent, struct error *why);

// One connection of feed_follow's: it fills why with how it ended.
typedef void feed_connect_fn(void *ctx, struct netclient_cancel *cancel, struct error *why);
// Hears each connection's ending.
typedef void feed_failed_fn(void *ctx, const struct error *why);

// Runs connect until cancel ends, reconnecting after each failure with a pause that starts at a
// second and doubles up to retry_most_ms; a connection that lasted longer than retry_most_ms
// starts the pause over. failed hears each connection's error. Go's Follow, on the monotonic
// clock.
void feed_follow(struct netclient_cancel *cancel, uint64_t retry_most_ms, feed_connect_fn *connect,
                 feed_failed_fn *failed, void *ctx);

// ---- What the Go package's helpers give

// Go's time.Duration.String of ns nanoseconds ("50ms", "1m30s"), appended to out.
void feed_duration_text(int64_t ns, struct buf *out);

#endif
