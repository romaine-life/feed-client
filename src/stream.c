// The follower that reads an ntfy topic's live stream and reconnects (Go's follow.go).
#include <stdlib.h>
#include <string.h>

#include "internal.h"
#include "platform/core.h"
#include "platform/thread.h"
#include "retry.h"

// The longest line the stream takes, as Go's bufio.Scanner is set up: 512 KiB.
static constexpr size_t max_line = (size_t)512 * 1024;

// Ten years, which stands for never.
static constexpr uint64_t never_ms = 10ULL * 365 * 24 * 3600 * 1000;

static struct platform_mutex default_lock = PLATFORM_MUTEX_INIT;
static struct netclient_client *default_http;

#ifdef TEST_BUILD
// The test build's leak list counts the default client, which the process keeps.
static void free_default_client(void) {
    netclient_client_free(default_http);
    default_http = nullptr;
}
#endif

// Go's http.DefaultClient as a netclient client: one attempt, connecting bounded, the answer's
// head and body not.
static struct netclient_client *default_client(void) {
    platform_mutex_lock(&default_lock);
    if (default_http == nullptr) {
        struct netclient_options o = {.headers_ms = never_ms, .idle_ms = never_ms, .no_retry = true};
        default_http = netclient_client_new(&o);
#ifdef TEST_BUILD
        if (atexit(free_default_client) != 0) {
            fault("feed: atexit failed");
        }
#endif
    }
    struct netclient_client *c = default_http;
    platform_mutex_unlock(&default_lock);
    return c;
}

// Cancels a stream once it has been silent too long; silence_reset starts the wait again. The watch
// pauses until the deadline it read (ix/retry's retry_pause, which silence_stop's stop ends at once),
// then looks again, as a reset may have moved it on meanwhile.
struct silence {
    struct platform_mutex lock;
    uint64_t deadline_ms;
    uint64_t limit_ms;
    struct retry_stop *stop; // stopped under lock, so no cancel comes once silence_stop has begun
    struct netclient_cancel *cancel;
    struct platform_thread *thread;
};

static void silence_watch(void *arg) {
    struct silence *s = arg;
    for (;;) {
        platform_mutex_lock(&s->lock);
        uint64_t now = platform_timer_ms();
        bool stopped = retry_stopped(s->stop);
        bool silent = !stopped && now >= s->deadline_ms;
        if (silent) {
            netclient_cancel_cancel(s->cancel);
        }
        uint64_t left = stopped || silent ? 0 : s->deadline_ms - now;
        platform_mutex_unlock(&s->lock);
        if (stopped || silent || !retry_pause(s->stop, left)) {
            return;
        }
    }
}

static void silence_start(struct silence *s, uint64_t limit_ms, struct netclient_cancel *cancel) {
    *s = (struct silence){.limit_ms = limit_ms, .cancel = cancel, .stop = retry_stop_new()};
    platform_mutex_init(&s->lock);
    s->deadline_ms = platform_timer_ms() + limit_ms;
    struct error err;
    if (platform_thread_start(silence_watch, s, 0, "feed-silence", &s->thread, &err) != status_ok) {
        fault("feed: %s", err.text);
    }
}

static void silence_reset(struct silence *s) {
    platform_mutex_lock(&s->lock);
    s->deadline_ms = platform_timer_ms() + s->limit_ms;
    platform_mutex_unlock(&s->lock);
}

static void silence_stop(struct silence *s) {
    platform_mutex_lock(&s->lock);
    retry_stop_now(s->stop);
    platform_mutex_unlock(&s->lock);
    platform_thread_join(s->thread);
    retry_stop_free(s->stop);
    platform_mutex_finish(&s->lock);
}

static void said_nothing(const struct feed_stream *s, struct error *why) {
    struct buf d;
    buf_init(&d, alloc_heap());
    uint64_t ms = s->silent_ms > (uint64_t)INT64_MAX / 1'000'000 ? (uint64_t)INT64_MAX / 1'000'000 : s->silent_ms;
    feed_duration_text((int64_t)ms * 1'000'000, &d);
    error_set(why, "ntfy said nothing for %.*s", FEED_S(buf_str(&d)));
    buf_drop(&d);
}

static void line(const struct feed_stream *s, str text, struct silence *quiet) {
    silence_reset(quiet);
    if (s->heard != nullptr) {
        s->heard(s->ctx);
    }
    struct feed_message m = {};
    struct error err;
    if (decl_json_read(&feed_message_decl, text, &m, alloc_heap(), &err) != status_ok) {
        if (s->unreadable != nullptr) {
            s->unreadable(s->ctx, error_text(&err));
        }
        return;
    }
    if (str_eq(buf_str(&m.event), STR("open"))) {
        if (s->opened != nullptr) {
            s->opened(s->ctx);
        }
    } else if (str_eq(buf_str(&m.event), STR("message"))) {
        if (s->message != nullptr) {
            s->message(s->ctx, &m);
        }
    }
    decl_drop(&feed_message_decl, &m);
}

static str drop_cr(str l) {
    if (l.len > 0 && l.ptr[l.len - 1] == '\r') {
        l.len--;
    }
    return l;
}

// Go's bufio.Scanner with ScanLines over the body: each line, its \r dropped, and a last line
// without a newline once the body ends or fails; a line that fills 512 KiB unfinished stops it.
// Says how a read failed in *failed and failed_why, if one did.
static void scan(const struct feed_stream *s, struct netclient_response *body, struct silence *quiet, bool *failed,
                 struct error *failed_why) {
    struct buf pending;
    buf_init(&pending, alloc_heap());
    size_t chunk_size = (size_t)64 * 1024;
    char *chunk = ALLOC(alloc_heap(), char, chunk_size);
    bool ended = false;
    *failed = false;
    for (;;) {
        size_t start = 0;
        for (;;) {
            str rest = str_slice(buf_str(&pending), start, pending.len - start);
            size_t nl = str_find(rest, STR("\n"));
            if (nl == rest.len) {
                break;
            }
            line(s, drop_cr(str_slice(rest, 0, nl)), quiet);
            start += nl + 1;
        }
        if (start > 0) {
            memmove(pending.ptr, &pending.ptr[start], pending.len - start);
            pending.len -= start;
        }
        if (ended || *failed) {
            if (pending.len > 0) {
                line(s, drop_cr(buf_str(&pending)), quiet);
            }
            break;
        }
        if (pending.len >= max_line) {
            *failed = true;
            error_set(failed_why, "bufio.Scanner: token too long");
            break;
        }
        size_t room = max_line - pending.len < chunk_size ? max_line - pending.len : chunk_size;
        size_t got = 0;
        struct netclient_error err;
        if (netclient_response_read(body, chunk, room, &got, &err) != status_ok) {
            *failed = true;
            error_set(failed_why, "%.*s", FEED_S(netclient_error_text(&err)));
        } else if (got == 0) {
            ended = true;
        } else {
            buf_put(&pending, (str){chunk, got});
        }
    }
    ALLOC_DROP(alloc_heap(), chunk, chunk_size);
    buf_drop(&pending);
}

void feed_stream_read(const struct feed_stream *s, struct netclient_cancel *parent, struct error *why) {
    struct netclient_cancel *own = nullptr;
    if (parent == nullptr) {
        parent = own = netclient_cancel_new();
    }
    struct netclient_cancel *ctx = netclient_cancel_child(parent);
    struct buf auth;
    buf_init(&auth, alloc_heap());
    buf_put(&auth, STR("Bearer "));
    buf_put(&auth, s->token);
    struct netclient_header headers[] = {{STR("Authorization"), buf_str(&auth)}};
    struct netclient_request req = {
        .method = STR("GET"),
        .url = s->url,
        .headers = headers,
        .header_count = 1,
        .cancel = ctx,
    };
    struct silence quiet;
    silence_start(&quiet, s->silent_ms, ctx);
    struct netclient_client *client = s->client != nullptr ? s->client : default_client();
    struct netclient_response *resp = nullptr;
    struct netclient_error err;
    if (feed_ntfy_send(client, &req, &resp, &err) != status_ok) {
        // The silence ran out before ntfy answered: that is ntfy saying nothing too, however long
        // the connection took.
        if (netclient_cancel_ended(parent) == netclient_ended_not &&
            netclient_cancel_ended(ctx) != netclient_ended_not) {
            said_nothing(s, why);
        } else {
            error_set(why, "%.*s", FEED_S(netclient_error_text(&err)));
        }
    } else if (netclient_response_status(resp) != 200) {
        error_set(why, "answered %.*s", FEED_S(netclient_response_status_line(resp)));
    } else {
        bool failed;
        struct error failed_why = {};
        scan(s, resp, &quiet, &failed, &failed_why);
        netclient_response_free(resp);
        resp = nullptr;
        silence_stop(&quiet);
        quiet.thread = nullptr;
        bool canceled = netclient_cancel_ended(ctx) == netclient_ended_canceled &&
                        str_eq(error_text(&failed_why), STR("context canceled"));
        if (failed && !canceled) {
            *why = failed_why;
        } else if (netclient_cancel_ended(parent) == netclient_ended_not &&
                   netclient_cancel_ended(ctx) != netclient_ended_not) {
            said_nothing(s, why);
        } else if (netclient_cancel_ended(parent) != netclient_ended_not) {
            str words = netclient_ended_text(netclient_cancel_ended(parent));
            error_set(why, "%.*s", FEED_S(words));
        } else {
            error_set(why, "ntfy closed the connection");
        }
    }
    if (resp != nullptr) {
        netclient_response_free(resp);
    }
    if (quiet.thread != nullptr) {
        silence_stop(&quiet);
    }
    memset(auth.ptr, 0, auth.len);
    buf_drop(&auth);
    netclient_cancel_unref(ctx);
    if (own != nullptr) {
        netclient_cancel_unref(own);
    }
}

void feed_follow(struct netclient_cancel *cancel, uint64_t retry_most_ms, feed_connect_fn *connect,
                 feed_failed_fn *failed, void *ctx) {
    uint64_t pause = 1000;
    while (netclient_cancel_ended(cancel) == netclient_ended_not) {
        uint64_t started = platform_timer_ms();
        struct error why;
        error_set(&why, "%s", "");
        connect(ctx, cancel, &why);
        if (netclient_cancel_ended(cancel) != netclient_ended_not) {
            return;
        }
        if (failed != nullptr) {
            failed(ctx, &why);
        }
        if (platform_timer_ms() - started > retry_most_ms) {
            pause = 1000;
        }
        (void)netclient_cancel_sleep(cancel, pause);
        pause = pause * 2 < retry_most_ms ? pause * 2 : retry_most_ms;
    }
}
