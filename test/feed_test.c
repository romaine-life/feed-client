// The Rust's tests (rust/src/tests.rs and tests_outbox.rs: the Go package's schema_test.go,
// outbox_test.go and follow_test.go carried over, and the parts the Go tests leave to the
// comparison), on a stand-in ntfy on a local port (server.h), and tests of what the package keeps
// of Go: its JSON, its quoting, its durations.
#include "feed.h"

#include <test_harness.h>
#include <inttypes.h>
#include <stdio.h>
#include <string.h>

#include "../src/internal.h"
#include "platform/core.h"
#include "platform/thread.h"
#include "server.h"

// ---- Helpers

static void set(struct buf *b, const char *text) {
    buf_init(b, alloc_heap());
    buf_put(b, str_from(text));
}

static int64_t unix_now(void) {
    return platform_unix_ns() / 1'000'000'000;
}

static void example_event(struct feed_event *e, const char *id) {
    *e = (struct feed_event){.time = unix_now()};
    set(&e->schema, FEED_SCHEMA);
    set(&e->id, id);
    set(&e->source, "forgejo");
    set(&e->action, "opened");
    set(&e->subject.type, "pull-request");
    set(&e->subject.name, "A real event");
    set(&e->key, "repo #1");
}

static void drop_events(struct feed_event *events, size_t count) {
    for (size_t i = 0; i < count; i++) {
        decl_drop(&feed_event_decl, &events[i]);
    }
}

// A folder of its own under the temporary folder, as tempfile's tempdir.
static void temp_dir(struct buf *dir) {
    static int made;
    buf_init(dir, alloc_heap());
    struct buf base;
    buf_init(&base, alloc_heap());
    platform_temp_dir(&base);
    uint32_t n = 0;
    struct error err;
    if (platform_random(&n, sizeof n, &err) != status_ok) {
        fault("%s", err.text);
    }
    char leaf[64];
    int len = snprintf(leaf, sizeof leaf, "feed-test-%" PRIu32 "-%d-%08" PRIx32, platform_process_id(), ++made, n);
    platform_path_join(dir, buf_str(&base), (str){leaf, (size_t)len});
    buf_drop(&base);
    if (platform_dir_create_all(buf_str(dir), &err) != status_ok) {
        fault("%s", err.text);
    }
}

// Removes the folder and the files in it.
static void temp_dir_remove(struct buf *dir) {
    struct platform_buf_list names;
    platform_buf_list_init(&names, alloc_heap());
    struct error err;
    if (platform_dir_list(buf_str(dir), &names, &err) != status_ok) {
        fault("%s", err.text);
    }
    for (size_t i = 0; i < names.len; i++) {
        struct buf path;
        buf_init(&path, alloc_heap());
        platform_path_join(&path, buf_str(dir), buf_str(&names.items[i]));
        if (platform_file_remove(buf_str(&path), &err) != status_ok) {
            fault("%s", err.text);
        }
        buf_drop(&path);
    }
    platform_buf_list_drop(&names);
    if (platform_dir_remove(buf_str(dir), &err) != status_ok) {
        fault("%s", err.text);
    }
    buf_drop(dir);
}

// The tests' outbox: a folder of its own, a token, and a client of one attempt.
struct outbox {
    struct buf dir, token_file;
    struct netclient_client *http;
    char url[96];
    struct feed_config c;
};

static void outbox_open(struct outbox *o) {
    temp_dir(&o->dir);
    buf_init(&o->token_file, alloc_heap());
    platform_path_join(&o->token_file, buf_str(&o->dir), STR("token"));
    struct error err;
    if (platform_file_write(buf_str(&o->token_file), STR("test-token"), &err) != status_ok) {
        fault("%s", err.text);
    }
    struct netclient_options opts = {.no_retry = true};
    o->http = netclient_client_new(&opts);
    snprintf(o->url, sizeof o->url, "http://127.0.0.1:1");
    o->c = (struct feed_config){
        .dir = buf_str(&o->dir),
        .url = str_from(o->url),
        .topic = STR("activity"),
        .token_file = buf_str(&o->token_file),
        .http = o->http,
    };
}

static void outbox_at(struct outbox *o, const struct server *srv) {
    snprintf(o->url, sizeof o->url, "http://%s", srv->addr);
    o->c.url = str_from(o->url);
}

static void outbox_close(struct outbox *o) {
    netclient_client_free(o->http);
    buf_drop(&o->token_file);
    temp_dir_remove(&o->dir);
}

// What waits in the outbox now.
static size_t queued(const struct outbox *o, struct feed_pending *p) {
    struct buf path, text;
    buf_init(&path, alloc_heap());
    buf_init(&text, alloc_heap());
    platform_path_join(&path, buf_str(&o->dir), STR("outbox.json"));
    struct error err;
    if (platform_file_read(buf_str(&path), &text, &err) != status_ok ||
        decl_json_read(&feed_pending_decl, buf_str(&text), p, alloc_heap(), &err) != status_ok) {
        fault("%s", err.text);
    }
    buf_drop(&path);
    buf_drop(&text);
    return p->queue.value.len;
}

static size_t queued_count(const struct outbox *o) {
    struct feed_pending p = {};
    size_t n = queued(o, &p);
    decl_drop(&feed_pending_decl, &p);
    return n;
}

static void reply_200(void *ctx, size_t hit, const struct seen *req, struct conn *c) {
    (void)ctx, (void)hit, (void)req;
    server_reply(c, 200, STR("{\"id\":\"accepted\"}"));
}

static void reply_503(void *ctx, size_t hit, const struct seen *req, struct conn *c) {
    (void)ctx, (void)hit, (void)req;
    server_reply(c, 503, STR("offline\n"));
}

// ---- The schema (schema_test.go)

// at-update reports its app execution aliases (AU-7) as registered and removed; an event the
// schema refused failed every PC's run (SHOWS-32).
TEST(at_update_alias_events_are_valid) {
    const char *actions[] = {"registered", "removed"};
    for (size_t i = 0; i < 2; i++) {
        struct feed_event e = {};
        set(&e.schema, FEED_SCHEMA);
        set(&e.source, "at-update");
        set(&e.action, actions[i]);
        set(&e.subject.type, "app-aliases");
        set(&e.subject.name, "shows");
        struct error why;
        EXPECT_EQ(feed_event_valid(&e, &why), status_ok);
        struct buf text;
        buf_init(&text, alloc_heap());
        feed_event_subject_text(&e, &text);
        EXPECT_STR_EQ(buf_str(&text), STR("app aliases shows"));
        buf_drop(&text);
        decl_drop(&feed_event_decl, &e);
    }
}

// at-update reports the world's move (ATT-55): the world moved onto a new build, its environment
// pushed, and each role the move restarted.
TEST(world_events_are_valid) {
    const char *cases[][4] = {
        {"moved", "world", "at", "world at"},
        {"updated", "world", "at", "world at"},
        {"restarted", "role", "tuner", "role tuner"},
    };
    for (size_t i = 0; i < 3; i++) {
        struct feed_event e = {};
        set(&e.schema, FEED_SCHEMA);
        set(&e.source, "at-update");
        set(&e.action, cases[i][0]);
        set(&e.subject.type, cases[i][1]);
        set(&e.subject.name, cases[i][2]);
        struct error why;
        EXPECT_EQ(feed_event_valid(&e, &why), status_ok);
        struct buf text;
        buf_init(&text, alloc_heap());
        feed_event_subject_text(&e, &text);
        EXPECT_STR_EQ(buf_str(&text), str_from(cases[i][3]));
        buf_drop(&text);
        decl_drop(&feed_event_decl, &e);
    }
}

// What Go 1.26 answered for the same text: Valid's quoting, and a badge for an unknown action.
TEST(valid_and_badge_word_as_go_does) {
    struct feed_event e = {};
    set(&e.schema, "at.activity/v2");
    struct error why;
    CHECK_EQ(feed_event_valid(&e, &why), status_failed);
    EXPECT_STR_EQ(error_text(&why), STR("uses format \"at.activity/v2\"; this viewer reads at.activity/v1"));
    buf_drop(&e.schema);
    set(&e.schema, FEED_SCHEMA);
    set(&e.source, "x");
    set(&e.subject.name, "n");
    set(&e.action, "deployed\t\"\xC2\xA0\xE2\x80\x8B\xF0\x9F\x98\x80\xFF");
    CHECK_EQ(feed_event_valid(&e, &why), status_failed);
    EXPECT_STR_EQ(error_text(&why),
                  STR("has unknown action \"deployed\\t\\\"\\u00a0\\u200b\xF0\x9F\x98\x80\\xff\""));
    struct buf b;
    buf_init(&b, alloc_heap());
    feed_badge(STR("deployed-x"), &b);
    EXPECT_STR_EQ(buf_str(&b), STR("[?] DEPLOYED-X"));
    buf_clear(&b);
    feed_badge(STR("merged"), &b);
    EXPECT_STR_EQ(buf_str(&b), STR("[Y] MERGED"));
    buf_drop(&b);
    decl_drop(&feed_event_decl, &e);
}

TEST(sentences_read_the_same_from_every_source) {
    struct feed_event e = {};
    set(&e.action, "failed");
    set(&e.subject.type, "scheduled-task");
    set(&e.subject.name, "nightly");
    set(&e.machine, "upstairspc");
    struct buf s;
    buf_init(&s, alloc_heap());
    feed_event_sentence(&e, &s);
    EXPECT_STR_EQ(buf_str(&s), STR("Scheduled task nightly failed on upstairspc"));
    decl_drop(&feed_event_decl, &e);

    buf_clear(&s);
    set(&e.action, "upgraded");
    set(&e.subject.type, "package");
    set(&e.subject.name, "git");
    set(&e.key, "winget");
    set(&e.from, "2.46");
    set(&e.to, "2.47");
    feed_event_sentence(&e, &s);
    EXPECT_STR_EQ(buf_str(&s), STR("Upgraded package winget: git from 2.46 to 2.47"));
    decl_drop(&feed_event_decl, &e);

    buf_clear(&s);
    set(&e.action, "proven");
    set(&e.subject.type, "machine");
    set(&e.subject.name, "nelsonpc");
    set(&e.machine, "nelsonpc");
    feed_event_sentence(&e, &s);
    EXPECT_STR_EQ(buf_str(&s), STR("nelsonpc proved its boot"));
    decl_drop(&feed_event_decl, &e);
    buf_drop(&s);
}

TEST(vocabulary_lists_every_action_and_subject_type) {
    struct buf v;
    buf_init(&v, alloc_heap());
    feed_vocabulary(&v);
    CHECK(str_starts_with(buf_str(&v), STR("at.activity/v1\n\nactions:\n  added       Added {s}\n")));
    EXPECT_CONTAINS(buf_str(&v), "  waiting     {s} is waiting\n\nsubject types:\n  app-aliases\n");
    EXPECT(str_ends_with(buf_str(&v), STR("  tool\n  world\n")));
    buf_drop(&v);
    for (size_t i = 1; i < feed_action_count; i++) {
        EXPECT_LT(strcmp(feed_actions[i - 1].key, feed_actions[i].key), 0);
    }
    for (size_t i = 1; i < feed_subject_type_count; i++) {
        EXPECT_LT(strcmp(feed_subject_types[i - 1].key, feed_subject_types[i].key), 0);
    }
    EXPECT_EQ(feed_action_count, 28);
    EXPECT_EQ(feed_subject_type_count, 28);
}

// The ID is the SHA-256 of the event's JSON as Go writes it, with <, > and & escaped, and the text
// cleaned first.
TEST(canonical_cleans_and_writes_json_as_go_does) {
    struct feed_event e = {.time = 1'700'000'000, .closed = {true, false}};
    set(&e.source, "  forgejo\x07\x7f\xC2\x85x ");
    set(&e.action, "merged");
    set(&e.subject.type, "pull-request");
    set(&e.subject.name, "a <b> & c\xE2\x80\xA8 d\xFF");
    feed_event_canonical(&e);
    EXPECT_STR_EQ(buf_str(&e.source), STR("forgejo x"));
    EXPECT_STR_EQ(buf_str(&e.subject.name), STR("a <b> & c d\xEF\xBF\xBD"));
    EXPECT_EQ(e.id.len, 32);
    struct buf json;
    buf_init(&json, alloc_heap());
    buf_clear(&e.id);
    feed_event_json(&e, &json);
    EXPECT_STR_EQ(buf_str(&json),
                  STR("{\"schema\":\"at.activity/v1\",\"id\":\"\",\"time\":1700000000,\"source\":\"forgejo x\","
                      "\"action\":\"merged\",\"subject\":{\"type\":\"pull-request\",\"name\":\"a \\u003cb\\u003e "
                      "\\u0026 c d\xEF\xBF\xBD\"},\"closed\":false}"));
    buf_drop(&json);
    decl_drop(&feed_event_decl, &e);
}

TEST(durations_read_as_gos) {
    struct {
        int64_t ns;
        const char *want;
    } cases[] = {
        {0, "0s"},
        {1, "1ns"},
        {1'500, "1.5\xC2\xB5s"},
        {50'000'000, "50ms"},
        {1'500'000'000, "1.5s"},
        {90 * 1'000'000'000LL, "1m30s"},
        {3'723'500'000'000LL, "1h2m3.5s"},
        {-2'000'000'000, "-2s"},
    };
    for (size_t i = 0; i < sizeof cases / sizeof cases[0]; i++) {
        struct buf d;
        buf_init(&d, alloc_heap());
        feed_duration_text(cases[i].ns, &d);
        EXPECT_STR_EQ(buf_str(&d), str_from(cases[i].want));
        buf_drop(&d);
    }
}

// ---- The outbox (outbox_test.go)

#define FEED_PUBLICATION(X) X(string, message, "message")
DECL_RECORD(feed_publication, FEED_PUBLICATION);
DECL_DESCRIBE(feed_publication, FEED_PUBLICATION, .defaulted = true);

static void then_200(void *ctx, size_t hit, const struct seen *req, struct conn *c) {
    (void)ctx, (void)req;
    if (hit == 1) {
        server_reply(c, 503, STR("offline\n"));
    } else {
        server_reply(c, 200, STR("{\"id\":\"accepted\"}"));
    }
}

TEST(retries_without_losing_or_inventing_events) {
    struct server *srv = server_start(then_200, nullptr);
    struct outbox o;
    outbox_open(&o);
    outbox_at(&o, srv);
    struct feed_event e;
    example_event(&e, "stable");
    struct error err;
    CHECK_EQ(feed_enqueue(&o.c, &e, 1, &err), status_ok);
    EXPECT_EQ(feed_flush(nullptr, &o.c, &err), status_failed); // failed delivery must be reported
    EXPECT_EQ(queued_count(&o), 1);
    CHECK_EQ(feed_enqueue(&o.c, &e, 1, &err), status_ok);
    CHECK_EQ(feed_flush(nullptr, &o.c, &err), status_ok);
    EXPECT_EQ(queued_count(&o), 0); // an acknowledged event stayed queued
    platform_mutex_lock(&srv->lock);
    CHECK_EQ(srv->seen_count, 2);
    for (size_t i = 0; i < srv->seen_count; i++) {
        EXPECT_STR_EQ(buf_str(&srv->seen[i].authorization), STR("Bearer test-token"));
        struct feed_publication p = {};
        struct feed_event got = {};
        CHECK_EQ(decl_json_read(&feed_publication_decl, buf_str(&srv->seen[i].body), &p, alloc_heap(), &err),
                 status_ok);
        CHECK_EQ(decl_json_read(&feed_event_decl, buf_str(&p.message), &got, alloc_heap(), &err), status_ok);
        EXPECT_STR_EQ(buf_str(&got.id), STR("stable"));
        decl_drop(&feed_event_decl, &got);
        decl_drop(&feed_publication_decl, &p);
    }
    EXPECT_CONTAINS(buf_str(&srv->seen[0].body), ",\"priority\":1,\"title\":\"ecosystem activity\",\"topic\":\"activity\"}");
    platform_mutex_unlock(&srv->lock);
    decl_drop(&feed_event_decl, &e);
    outbox_close(&o);
    server_stop(srv);
}

struct producer {
    const struct feed_config *c;
    int i;
    enum status got;
};

static void produce(void *arg) {
    struct producer *p = arg;
    char id[16];
    snprintf(id, sizeof id, "%d", p->i);
    struct feed_event e;
    example_event(&e, id);
    struct error err;
    p->got = feed_enqueue(p->c, &e, 1, &err);
    decl_drop(&feed_event_decl, &e);
}

TEST(concurrent_producers_share_one_outbox) {
    struct outbox o;
    outbox_open(&o);
    struct producer producers[12];
    struct platform_thread *threads[12];
    for (int i = 0; i < 12; i++) {
        producers[i] = (struct producer){.c = &o.c, .i = i, .got = status_failed};
        struct error err;
        CHECK_EQ(platform_thread_start(produce, &producers[i], 0, "producer", &threads[i], &err), status_ok);
    }
    for (int i = 0; i < 12; i++) {
        platform_thread_join(threads[i]);
        EXPECT_EQ(producers[i].got, status_ok);
    }
    EXPECT_EQ(queued_count(&o), 12);
    outbox_close(&o);
}

TEST(saturated_outbox_still_drains_when_a_producer_cannot_enqueue) {
    struct server *srv = server_start(reply_200, nullptr);
    struct outbox o;
    outbox_open(&o);
    outbox_at(&o, srv);
    struct feed_event *events = ALLOC(alloc_heap(), struct feed_event, FEED_MAX_EVENTS);
    for (size_t i = 0; i < FEED_MAX_EVENTS; i++) {
        char id[16];
        snprintf(id, sizeof id, "%zu", i);
        example_event(&events[i], id);
    }
    struct error err;
    CHECK_EQ(feed_enqueue(&o.c, events, FEED_MAX_EVENTS, &err), status_ok);
    drop_events(events, FEED_MAX_EVENTS);
    ALLOC_DROP(alloc_heap(), events, FEED_MAX_EVENTS);
    struct feed_event next;
    example_event(&next, "next");
    // A full queue acknowledged a rejected event.
    EXPECT_EQ(feed_publish(nullptr, &o.c, &next, 1, &err), status_failed);
    EXPECT_CONTAINS(error_text(&err), "activity outbox has 10000 pending events; delivery needs attention\n");
    EXPECT_EQ(queued_count(&o), FEED_MAX_EVENTS - 20); // a full queue stopped draining
    // The producer can retry once delivery freed space.
    EXPECT_EQ(feed_enqueue(&o.c, &next, 1, &err), status_ok);
    decl_drop(&feed_event_decl, &next);
    outbox_close(&o);
    server_stop(srv);
}

// The waiting item says how much is stuck and since when (AHT-83).
TEST(flush_names_what_is_waiting) {
    struct server *srv = server_start(reply_503, nullptr);
    struct outbox o;
    outbox_open(&o);
    outbox_at(&o, srv);
    int64_t ago[] = {(3LL * 60 + 42) * 60, 60, 0};
    struct feed_event events[3];
    for (size_t i = 0; i < 3; i++) {
        char id[8];
        snprintf(id, sizeof id, "e%zu", i);
        example_event(&events[i], id);
        events[i].time = unix_now() - ago[i];
    }
    struct error err;
    CHECK_EQ(feed_enqueue(&o.c, events, 3, &err), status_ok);
    drop_events(events, 3);
    CHECK_EQ(feed_flush(nullptr, &o.c, &err), status_failed);
    EXPECT(str_starts_with(error_text(&err),
                           STR("3 dispatches, the oldest from 3.7 hours ago: ntfy answered 503")));
    outbox_close(&o);
    server_stop(srv);
}

// A backlog larger than one run sends is still reported, not left silent.
TEST(flush_reports_a_backlog_it_could_not_finish) {
    struct server *srv = server_start(reply_200, nullptr);
    struct outbox o;
    outbox_open(&o);
    outbox_at(&o, srv);
    struct feed_event events[FEED_SEND_LIMIT + 2];
    for (size_t i = 0; i < FEED_SEND_LIMIT + 2; i++) {
        char id[8];
        snprintf(id, sizeof id, "e%zu", i);
        example_event(&events[i], id);
        events[i].time = unix_now() - 90;
    }
    struct error err;
    CHECK_EQ(feed_enqueue(&o.c, events, FEED_SEND_LIMIT + 2, &err), status_ok);
    drop_events(events, FEED_SEND_LIMIT + 2);
    CHECK_EQ(feed_flush(nullptr, &o.c, &err), status_failed);
    EXPECT_STR_EQ(error_text(&err),
                  STR("2 dispatches, the oldest from 1 minute ago: sent 20 this run, the most one run sends"));
    EXPECT_EQ(feed_flush(nullptr, &o.c, &err), status_ok); // a drained outbox reported
    outbox_close(&o);
    server_stop(srv);
}

TEST(waiting_ages) {
    struct {
        int64_t ago;
        const char *want;
    } cases[] = {
        {0, "1 dispatch, the oldest from under a minute ago"},
        {5LL * 60, "1 dispatch, the oldest from 5 minutes ago"},
        {72LL * 3600, "1 dispatch, the oldest from 3 days ago"},
    };
    for (size_t i = 0; i < 3; i++) {
        struct feed_event e = {.time = 1'000'000 - cases[i].ago};
        struct buf w;
        buf_init(&w, alloc_heap());
        feed_waiting(&e, 1, 1'000'000 * 1'000'000'000LL, &w);
        EXPECT_STR_EQ(buf_str(&w), str_from(cases[i].want));
        buf_drop(&w);
    }
}

// ---- The follower (follow_test.go)

static void stream_server(void *ctx, size_t hit, const struct seen *req, struct conn *c) {
    (void)ctx, (void)hit;
    if (!str_eq(buf_str(&req->authorization), STR("Bearer secret"))) {
        server_reply(c, 401, STR("no\n"));
        return;
    }
    server_reply(c, 200,
                 STR("{\"event\":\"open\"}\n"
                     "not json\n"
                     "{\"event\":\"keepalive\"}\n"
                     "{\"id\":\"m1\",\"time\":5,\"event\":\"message\",\"message\":\"hello\"}\n"));
}

struct heard {
    int opened, heard, unreadable, messages;
    struct buf got;
};

static void on_opened(void *ctx) {
    ((struct heard *)ctx)->opened++;
}

static void on_heard(void *ctx) {
    ((struct heard *)ctx)->heard++;
}

static void on_unreadable(void *ctx, str why) {
    (void)why;
    ((struct heard *)ctx)->unreadable++;
}

static void on_message(void *ctx, const struct feed_message *m) {
    struct heard *h = ctx;
    h->messages++;
    buf_format(&h->got, "%.*s %" PRId64 " %.*s %.*s", FEED_S(buf_str(&m->id)), m->time, FEED_S(buf_str(&m->event)),
               FEED_S(buf_str(&m->message)));
}

TEST(stream_hands_on_open_and_messages_then_says_why_it_ended) {
    struct server *srv = server_start(stream_server, nullptr);
    char url[96];
    snprintf(url, sizeof url, "http://%s/activity/json", srv->addr);
    struct heard h = {};
    buf_init(&h.got, alloc_heap());
    struct feed_stream s = {
        .url = str_from(url),
        .token = STR("secret"),
        .silent_ms = 60'000,
        .ctx = &h,
        .opened = on_opened,
        .message = on_message,
        .heard = on_heard,
        .unreadable = on_unreadable,
    };
    struct error why;
    feed_stream_read(&s, nullptr, &why);
    EXPECT_STR_EQ(error_text(&why), STR("ntfy closed the connection"));
    EXPECT_EQ(h.opened, 1);
    EXPECT_EQ(h.heard, 4);
    EXPECT_EQ(h.unreadable, 1);
    EXPECT_EQ(h.messages, 1);
    EXPECT_STR_EQ(buf_str(&h.got), STR("m1 5 message hello"));
    buf_drop(&h.got);

    struct feed_stream wrong = {.url = str_from(url), .token = STR("wrong"), .silent_ms = 60'000};
    feed_stream_read(&wrong, nullptr, &why);
    EXPECT_CONTAINS(error_text(&why), "401"); // a refused sign-in
    server_stop(srv);
}

static void open_then_hang(void *ctx, size_t hit, const struct seen *req, struct conn *c) {
    (void)ctx, (void)hit, (void)req;
    server_send(c, STR("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n11\r\n{\"event\":\"open\"}\n\r\n"));
}

// The silence counts from the request, so on a busy runner it may run out while the connection is
// still being made (ix/ix run 426): either way it ends the same.
TEST(stream_gives_up_on_silence) {
    struct server *srv = server_start(open_then_hang, nullptr);
    char url[96];
    snprintf(url, sizeof url, "http://%s/activity/json", srv->addr);
    struct feed_stream s = {.url = str_from(url), .silent_ms = 50};
    struct error why;
    feed_stream_read(&s, nullptr, &why);
    EXPECT_STR_EQ(error_text(&why), STR("ntfy said nothing for 50ms"));
    server_stop(srv);
}

struct follower {
    int calls;
    struct buf failures;
};

static void connect_three_times(void *ctx, struct netclient_cancel *cancel, struct error *why) {
    struct follower *f = ctx;
    if (++f->calls == 3) {
        netclient_cancel_cancel(cancel);
        error_set(why, "context canceled");
        return;
    }
    error_set(why, "attempt %d", f->calls);
}

static void heard_failure(void *ctx, const struct error *why) {
    struct follower *f = ctx;
    buf_format(&f->failures, "%s;", why->text);
}

TEST(follow_reconnects_until_its_context_ends) {
    struct netclient_cancel *cancel = netclient_cancel_new();
    struct follower f = {};
    buf_init(&f.failures, alloc_heap());
    feed_follow(cancel, 10, connect_three_times, heard_failure, &f);
    EXPECT_EQ(f.calls, 3);
    EXPECT_STR_EQ(buf_str(&f.failures), STR("attempt 1;attempt 2;"));
    buf_drop(&f.failures);
    netclient_cancel_unref(cancel);
}

TEST(is_release_reads_forgejos_release_dispatch) {
    struct {
        const char *action, *name;
        bool want;
    } cases[] = {
        {"published", "avatar-pack v1.2.0", true},  {"updated", "avatar-pack v1.2.0", true},
        {"removed", "avatar-pack v1.2.0", false},   {"published", "avatar-packs v1", false},
        {"published", "avatars v0.1.3", false},
    };
    for (size_t i = 0; i < sizeof cases / sizeof cases[0]; i++) {
        char message[256];
        int len = snprintf(message, sizeof message,
                           "{\"schema\":\"at.activity/v1\",\"source\":\"forgejo\",\"action\":\"%s\","
                           "\"subject\":{\"type\":\"release\",\"name\":\"%s\"}}",
                           cases[i].action, cases[i].name);
        EXPECT_EQ(feed_is_release((str){message, (size_t)len}, STR("avatar-pack")), cases[i].want);
    }
    EXPECT(!feed_is_release(STR("{\"schema\":\"at.activity/v1\",\"source\":\"homesvc/nas\",\"action\":\"applied\","
                                "\"subject\":{\"type\":\"release\",\"name\":\"avatar-pack v1\"}}"),
                            STR("avatar-pack")));
    EXPECT(!feed_is_release(STR("not json"), STR("avatar-pack")));
}

// canonical's own clock: an event without a time takes the second it was made canonical, as Go's
// time.Now().Unix(), and its ID is made with that time.
TEST(canonical_takes_the_time_now) {
    struct feed_event e = {};
    set(&e.source, "forgejo");
    set(&e.action, "opened");
    set(&e.subject.type, "ticket");
    set(&e.subject.name, "x");
    struct feed_event c;
    feed_event_copy(&e, &c);
    int64_t before = unix_now();
    feed_event_canonical(&c);
    int64_t after = unix_now();
    EXPECT_LE(before, c.time);
    EXPECT_LE(c.time, after);
    e.time = c.time;
    feed_event_canonical_at_time(&e);
    struct buf a, b;
    buf_init(&a, alloc_heap());
    buf_init(&b, alloc_heap());
    feed_event_json(&c, &a);
    feed_event_json(&e, &b);
    EXPECT_STR_EQ(buf_str(&a), buf_str(&b));
    buf_drop(&a);
    buf_drop(&b);
    decl_drop(&feed_event_decl, &e);
    decl_drop(&feed_event_decl, &c);
}

struct second_holder {
    str dir;
    struct platform_mutex lock;
    struct platform_cond took;
    bool has;
};

static void take_the_lock(void *arg) {
    struct second_holder *h = arg;
    struct platform_file f;
    struct error err;
    if (feed_lock_outbox(h->dir, &f, &err) != status_ok) {
        fault("%s", err.text);
    }
    platform_mutex_lock(&h->lock);
    h->has = true;
    platform_cond_broadcast(&h->took);
    platform_mutex_unlock(&h->lock);
    feed_unlock_outbox(&f);
}

// The outbox's lock keeps a second holder waiting until the first lets go.
TEST(the_lock_is_exclusive) {
    struct buf dir;
    temp_dir(&dir);
    struct platform_file held;
    struct error err;
    CHECK_EQ(feed_lock_outbox(buf_str(&dir), &held, &err), status_ok);
    struct second_holder h = {.dir = buf_str(&dir)};
    platform_mutex_init(&h.lock);
    platform_cond_init(&h.took);
    struct platform_thread *t;
    CHECK_EQ(platform_thread_start(take_the_lock, &h, 0, "second-holder", &t, &err), status_ok);
    platform_mutex_lock(&h.lock);
    uint64_t until = platform_timer_ms() + 200;
    while (!h.has && platform_timer_ms() < until) {
        (void)platform_cond_wait_ms(&h.took, &h.lock, until - platform_timer_ms());
    }
    EXPECT(!h.has); // the lock was taken twice
    platform_mutex_unlock(&h.lock);
    feed_unlock_outbox(&held);
    platform_mutex_lock(&h.lock);
    until = platform_timer_ms() + 10'000;
    while (!h.has && platform_timer_ms() < until) {
        (void)platform_cond_wait_ms(&h.took, &h.lock, until - platform_timer_ms());
    }
    EXPECT(h.has);
    platform_mutex_unlock(&h.lock);
    platform_thread_join(t);
    platform_cond_finish(&h.took);
    platform_mutex_finish(&h.lock);
    temp_dir_remove(&dir);
}

static void count_told(void *ctx) {
    (*(int *)ctx)++;
}

// Queueing a dispatch calls the caller's told once it is durable; nothing newly queued calls it
// not at all (Go's TestEnqueueTellsWhatTheCallerSupplied).
TEST(enqueue_tells_what_the_caller_supplied) {
    struct outbox o;
    outbox_open(&o);
    int told = 0;
    o.c.told = count_told;
    o.c.told_ctx = &told;
    struct feed_event e;
    example_event(&e, "one");
    struct error err;
    CHECK_EQ(feed_enqueue(&o.c, &e, 1, &err), status_ok);
    EXPECT_EQ(told, 1);
    EXPECT_EQ(queued_count(&o), 1);
    CHECK_EQ(feed_enqueue(&o.c, &e, 1, &err), status_ok);
    CHECK_EQ(feed_enqueue(&o.c, nullptr, 0, &err), status_ok);
    EXPECT_EQ(told, 1); // told for nothing new
    decl_drop(&feed_event_decl, &e);
    outbox_close(&o);
}

// An outbox that isn't JSON is named, and the outbox file Go writes for a nil queue reads.
TEST(the_outbox_file_reads_as_go_writes_it) {
    struct outbox o;
    outbox_open(&o);
    struct buf path;
    buf_init(&path, alloc_heap());
    platform_path_join(&path, buf_str(&o.dir), STR("outbox.json"));
    struct error err;
    CHECK_EQ(platform_file_write(buf_str(&path), STR("{\"queue\":null,\"seen\":null}"), &err), status_ok);
    CHECK_EQ(feed_flush(nullptr, &o.c, &err), status_ok);
    struct feed_event e;
    example_event(&e, "one");
    CHECK_EQ(feed_enqueue(&o.c, &e, 1, &err), status_ok);
    EXPECT_EQ(queued_count(&o), 1);
    CHECK_EQ(platform_file_write(buf_str(&path), STR("{"), &err), status_ok);
    CHECK_EQ(feed_enqueue(&o.c, &e, 1, &err), status_failed);
    EXPECT(str_starts_with(error_text(&err), STR("activity outbox: ")));
    decl_drop(&feed_event_decl, &e);
    buf_drop(&path);
    outbox_close(&o);
}
