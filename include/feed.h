// The house's at.activity/v1 dispatch, as the Go package (feed) had it: the dispatch, its vocabulary and its rules
// (struct feed_event), and an ntfy stream's line (struct feed_message), for ix/feed's Switchyard. Nothing here
// reaches ntfy: the outbox's sends and the stream's follower went with feed-client's door, as ix reaches no outside
// system (SES-1020; kb absorbed-systems-during-genesis). The Go package that published to ntfy went too; it is in
// this repository's history.
//
// A call that can fail returns a status and fills a struct error, worded as the Go package's
// error was. What a call fills is the caller's: an event is given back with
// decl_drop(&feed_event_decl, &e), a struct buf with buf_drop.
#ifndef FEED_H
#define FEED_H

#include "base.h"
#include "decl.h"

// ---- The dispatch

// How long a dispatch is kept: ntfy's cache, and the Switchyard's archive.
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

// The most the Switchyard keeps.
#define FEED_MAX_EVENTS 10000

// One line of ntfy's JSON stream or poll: an "open", a "keepalive", or a "message" with its id and
// publish time (Unix seconds).
#define FEED_MESSAGE(X)                                                                                                \
    X(string, id, "id")                                                                                                \
    X(i64, time, "time")                                                                                               \
    X(string, event, "event")                                                                                          \
    X(string, message, "message")
DECL_RECORD(feed_message, FEED_MESSAGE);

#endif
