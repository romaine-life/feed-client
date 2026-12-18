// The durable outbox that publishes dispatches to an ntfy topic (Go's outbox.go and lock_*.go):
// feed_enqueue acknowledges only a durable local write, feed_flush removes a dispatch only after
// ntfy acknowledges it, and feed_publish does both. Every failure is worded as the Go's, a file's
// as platform words it.
#include <stdio.h>
#include <string.h>

#include "internal.h"
#include "feed_doors.h"
#include "platform/core.h"

static constexpr int64_t second_ns = 1'000'000'000;
static constexpr int64_t minute_ns = 60 * second_ns;
static constexpr int64_t hour_ns = 60 * minute_ns;

// The pending events' seen map's C type.
typedef typeof(((struct feed_pending *)nullptr)->seen.value) feed_seen_map;
typedef typeof(((struct feed_pending *)nullptr)->queue.value) feed_queue_list;

static void outbox_path(const struct feed_config *c, struct buf *out) {
    platform_path_join(out, c->dir, STR("outbox.json"));
}

STATUS static enum status read_outbox(const struct feed_config *c, struct feed_pending *s, struct error *err) {
    *s = (struct feed_pending){};
    struct buf path, text;
    buf_init(&path, alloc_heap());
    buf_init(&text, alloc_heap());
    outbox_path(c, &path);
    enum status read = platform_file_read(buf_str(&path), &text, err);
    bool missing = read != status_ok && !platform_file_exists(buf_str(&path));
    buf_drop(&path);
    if (read != status_ok) {
        buf_drop(&text);
        if (!missing) {
            return status_failed;
        }
        s->seen.some = true;
        return status_ok;
    }
    struct error why;
    enum status got = decl_json_read(&feed_pending_decl, buf_str(&text), s, alloc_heap(), &why);
    buf_drop(&text);
    if (got != status_ok) {
        *s = (struct feed_pending){};
        error_set(err, "activity outbox: %s", why.text);
        return status_failed;
    }
    s->seen.some = true;
    return status_ok;
}

// Writes b to a new file beside path and renames it over path, so a reader sees the old outbox or
// the new one, never part of one.
STATUS static enum status write_atomic(str path, str b, struct error *err) {
    str dir = platform_path_parent(path);
    struct buf name;
    buf_init(&name, alloc_heap());
    struct platform_file f = {-1};
    // Go's os.CreateTemp: a random name, tried again while it is taken.
    for (int tries = 0;; tries++) {
        uint32_t n;
        if (platform_random(&n, sizeof n, err) != status_ok) {
            buf_drop(&name);
            return status_failed;
        }
        char leaf[32];
        int len = snprintf(leaf, sizeof leaf, ".activity-%u", (unsigned)n);
        buf_clear(&name);
        platform_path_join(&name, dir, (str){leaf, (size_t)len});
        if (platform_file_open(buf_str(&name), platform_open_new, &f, err) == status_ok) {
            break;
        }
        if (tries == 10'000 || !platform_file_exists(buf_str(&name))) {
            buf_drop(&name);
            return status_failed;
        }
    }
    enum status s = platform_file_write_all(f, b, err);
    if (s == status_ok) {
        s = platform_file_sync(f, err);
    }
    platform_file_close(&f);
    if (s == status_ok) {
        s = platform_file_rename(buf_str(&name), path, err);
    }
    struct error ignored;
    if (s != status_ok && platform_file_remove(buf_str(&name), &ignored) != status_ok) {
        // A temporary file left behind is only litter, as the Go's ignored os.Remove leaves it.
    }
    buf_drop(&name);
    return s;
}

STATUS static enum status save_outbox(const struct feed_config *c, const struct feed_pending *s, struct error *err) {
    struct buf serde, b, path;
    buf_init(&serde, alloc_heap());
    buf_init(&b, alloc_heap());
    buf_init(&path, alloc_heap());
    decl_json_write(&feed_pending_decl, s, decl_json_compact, &serde);
    gotext_json_escape(buf_str(&serde), &b);
    outbox_path(c, &path);
    enum status saved = write_atomic(buf_str(&path), buf_str(&b), err);
    buf_drop(&serde);
    buf_drop(&b);
    buf_drop(&path);
    return saved;
}

enum status feed_lock_outbox(str dir, struct platform_file *lock, struct error *err) {
    struct buf path;
    buf_init(&path, alloc_heap());
    platform_path_join(&path, dir, STR("outbox.lock"));
    enum status s = platform_file_open(buf_str(&path), platform_open_write, lock, err);
    buf_drop(&path);
    if (s != status_ok) {
        return s;
    }
    if (platform_file_lock(*lock, err) != status_ok) {
        platform_file_close(lock);
        return status_failed;
    }
    return status_ok;
}

void feed_unlock_outbox(struct platform_file *lock) {
    platform_file_unlock(*lock);
    platform_file_close(lock);
}

// Where key is in the seen map, or where it would go; *found says whether it is there.
static size_t seen_at(const feed_seen_map *seen, str key, bool *found) {
    size_t lo = 0, hi = seen->len;
    while (lo < hi) {
        size_t mid = lo + (hi - lo) / 2;
        int c = str_compare(buf_str(&seen->items[mid].key), key);
        if (c == 0) {
            *found = true;
            return mid;
        }
        if (c < 0) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    *found = false;
    return lo;
}

// Puts key at i, where seen_at says it goes.
static void seen_insert(feed_seen_map *seen, size_t i, str key, int64_t at) {
    (void)DECL_PUSH(*seen, alloc_heap());
    memmove(&seen->items[i + 1], &seen->items[i], (seen->len - 1 - i) * sizeof seen->items[0]);
    buf_init(&seen->items[i].key, alloc_heap());
    buf_put(&seen->items[i].key, key);
    seen->items[i].value = at;
}

// Keeps the seen entries no older than cutoff.
static void seen_retain(feed_seen_map *seen, int64_t cutoff) {
    size_t kept = 0;
    for (size_t i = 0; i < seen->len; i++) {
        if (seen->items[i].value >= cutoff) {
            seen->items[kept++] = seen->items[i];
        } else {
            buf_drop(&seen->items[i].key);
        }
    }
    seen->len = kept;
}

// Keeps events under the outbox's lock, saying in *queued whether any was newly queued.
STATUS static enum status enqueue_locked(const struct feed_config *c, const struct feed_event *events, size_t count,
                                         bool *queued, struct error *err) {
    struct platform_file lock;
    if (feed_lock_outbox(c->dir, &lock, err) != status_ok) {
        return status_failed;
    }
    struct feed_pending s;
    if (read_outbox(c, &s, err) != status_ok) {
        feed_unlock_outbox(&lock);
        return status_failed;
    }
    int64_t cutoff = (platform_unix_ns() - (int64_t)FEED_KEEP_DAYS * 24 * hour_ns) / second_ns;
    seen_retain(&s.seen.value, cutoff);
    enum status result = status_ok;
    for (size_t i = 0; i < count; i++) {
        struct feed_event e;
        feed_event_copy(&events[i], &e);
        feed_event_canonical(&e);
        bool found;
        size_t at = seen_at(&s.seen.value, buf_str(&e.id), &found);
        if (found) {
            decl_drop(&feed_event_decl, &e);
            continue;
        }
        s.queue.some = true;
        if (s.queue.value.len >= FEED_MAX_EVENTS) {
            decl_drop(&feed_event_decl, &e);
            error_set(err, "activity outbox has %d pending events; delivery needs attention", FEED_MAX_EVENTS);
            result = status_failed;
            break;
        }
        seen_insert(&s.seen.value, at, buf_str(&e.id), e.time);
        *DECL_PUSH(s.queue.value, alloc_heap()) = e;
        *queued = true;
    }
    if (result == status_ok) {
        result = save_outbox(c, &s, err);
    }
    decl_drop(&feed_pending_decl, &s);
    feed_unlock_outbox(&lock);
    return result;
}

enum status feed_enqueue(const struct feed_config *c, const struct feed_event *events, size_t count,
                         struct error *err) {
    bool queued = false;
    if (enqueue_locked(c, events, count, &queued, err) != status_ok) {
        return status_failed;
    }
    if (queued && c->told != nullptr) {
        c->told(c->told_ctx);
    }
    return status_ok;
}

void feed_elapsed(int64_t d, struct buf *out) {
    if (d < minute_ns) {
        buf_put(out, STR("under a minute"));
    } else if (d < 2 * minute_ns) {
        buf_put(out, STR("1 minute"));
    } else if (d < hour_ns) {
        buf_format(out, "%lld minutes", (long long)(d / minute_ns));
    } else {
        // Go's Duration.Hours.
        int64_t whole = d / hour_ns;
        double hours = (double)whole + (double)(d % hour_ns) / (60.0 * 60.0 * 1e9);
        if (d < 48 * hour_ns) {
            buf_format(out, "%.1f hours", hours);
        } else {
            buf_format(out, "%lld days", (long long)(hours / 24.0));
        }
    }
}

void feed_waiting(const struct feed_event *queue, size_t count, int64_t now_ns, struct buf *out) {
    int64_t oldest = 0;
    for (size_t i = 0; i < count; i++) {
        if (i == 0 || queue[i].time < oldest) {
            oldest = queue[i].time;
        }
    }
    buf_format(out, "%zu %s, the oldest from ", count, count == 1 ? "dispatch" : "dispatches");
    feed_elapsed(now_ns - oldest * second_ns, out);
    buf_put(out, STR(" ago"));
}

// Go's strings.TrimSpace over the token file's bytes: ASCII's white space and Unicode's.
static str trim_space(str s) {
    static const str spaces[] = {
        STR("\t"),         STR("\n"),         STR("\v"),         STR("\f"),         STR("\r"),
        STR(" "),          STR("\xC2\x85"),   STR("\xC2\xA0"),   STR("\xE1\x9A\x80"), STR("\xE2\x80\xA8"),
        STR("\xE2\x80\xA9"), STR("\xE2\x80\xAF"), STR("\xE2\x81\x9F"), STR("\xE3\x80\x80"),
    };
    for (bool cut = true; cut;) {
        cut = false;
        for (size_t i = 0; i < sizeof spaces / sizeof spaces[0]; i++) {
            if (str_starts_with(s, spaces[i])) {
                s = str_slice(s, spaces[i].len, s.len - spaces[i].len);
                cut = true;
            }
            if (str_ends_with(s, spaces[i])) {
                s.len -= spaces[i].len;
                cut = true;
            }
        }
        // U+2000 to U+200A: E2 80 80 to E2 80 8A.
        if (s.len >= 3 && (unsigned char)s.ptr[0] == 0xE2 && (unsigned char)s.ptr[1] == 0x80 &&
            (unsigned char)s.ptr[2] >= 0x80 && (unsigned char)s.ptr[2] <= 0x8A) {
            s = str_slice(s, 3, s.len - 3);
            cut = true;
        }
        if (s.len >= 3 && (unsigned char)s.ptr[s.len - 3] == 0xE2 && (unsigned char)s.ptr[s.len - 2] == 0x80 &&
            (unsigned char)s.ptr[s.len - 1] >= 0x80 && (unsigned char)s.ptr[s.len - 1] <= 0x8A) {
            s.len -= 3;
            cut = true;
        }
    }
    return s;
}

// Up to limit bytes of an answer's body, read and dropped; a failure to read is said in why.
STATUS static enum status drain(struct netclient_response *r, uint64_t limit, struct netclient_error *why) {
    char chunk[16384];
    uint64_t left = limit;
    while (left > 0) {
        size_t got = 0;
        size_t want = left < sizeof chunk ? (size_t)left : sizeof chunk;
        if (netclient_response_read(r, chunk, want, &got, why) != status_ok) {
            return status_failed;
        }
        if (got == 0) {
            break;
        }
        left -= got;
    }
    return status_ok;
}

// Removes the queue's first event.
static void drop_first(feed_queue_list *queue) {
    decl_drop(&feed_event_decl, &queue->items[0]);
    memmove(&queue->items[0], &queue->items[1], (queue->len - 1) * sizeof queue->items[0]);
    queue->len--;
}

// The body ntfy's publish takes: Go's map[string]any, so its keys sorted.
static void publication(const struct feed_config *c, const struct feed_event *e, struct buf *out) {
    struct buf message, serde;
    buf_init(&message, alloc_heap());
    buf_init(&serde, alloc_heap());
    feed_event_json(e, &message);
    struct decl_json_writer w;
    decl_json_writer_init(&w, &serde, decl_json_compact);
    decl_json_object_begin(&w);
    decl_json_key(&w, STR("message"));
    decl_json_string(&w, buf_str(&message));
    decl_json_key(&w, STR("priority"));
    decl_json_i64(&w, 1);
    decl_json_key(&w, STR("title"));
    decl_json_string(&w, STR("ecosystem activity"));
    decl_json_key(&w, STR("topic"));
    decl_json_string(&w, c->topic);
    decl_json_object_end(&w);
    gotext_json_escape(buf_str(&serde), out);
    buf_drop(&message);
    buf_drop(&serde);
}

enum status feed_ntfy_send(struct netclient_client *c, const struct netclient_request *req,
                           struct netclient_response **out, struct netclient_error *err) {
    struct decl_door_test test;
    if (decl_door_stand_in(req->url, &test)) {
        return feed_door_ntfy(&test, c, req, out, err);
    }
    str rest;
    if (decl_door_fits(str_from(feed_door_ntfy_far), req->url, &rest)) {
        return feed_door_ntfy(nullptr, c, req, out, err);
    }
    *err = (struct netclient_error){.fault = netclient_fault_other};
    error_set(&err->text, "%.*s: the feeds reach only %s (ix/feed-client's doors)", FEED_S(req->url),
              feed_door_ntfy_far);
    return status_failed;
}

STATUS static enum status send(struct netclient_cancel *cancel, const struct feed_config *c, struct feed_pending *s,
                               struct error *err) {
    struct buf file;
    buf_init(&file, alloc_heap());
    struct error why;
    if (platform_file_read(c->token_file, &file, &why) != status_ok) {
        buf_drop(&file);
        error_set(err, "activity sign-in: %s", why.text);
        return status_failed;
    }
    str token = trim_space(buf_str(&file));
    if (token.len == 0) {
        buf_drop(&file);
        error_set(err, "activity sign-in is missing");
        return status_failed;
    }
    struct buf auth, url;
    buf_init(&auth, alloc_heap());
    buf_init(&url, alloc_heap());
    buf_put(&auth, STR("Bearer "));
    buf_put(&auth, token);
    memset(file.ptr, 0, file.len);
    buf_drop(&file);
    str base = c->url;
    while (base.len > 0 && base.ptr[base.len - 1] == '/') {
        base.len--;
    }
    buf_put(&url, base);
    buf_put_byte(&url, '/');
    struct netclient_client *client = c->http != nullptr ? c->http : netclient_shared();
    struct netclient_header headers[] = {
        {STR("Authorization"), buf_str(&auth)},
        {STR("Content-Type"), STR("application/json")},
    };
    enum status result = status_ok;
    for (size_t n = 0; n < FEED_SEND_LIMIT && s->queue.value.len > 0; n++) {
        struct buf body;
        buf_init(&body, alloc_heap());
        publication(c, &s->queue.value.items[0], &body);
        struct netclient_request req = {
            .method = STR("POST"),
            .url = buf_str(&url),
            .headers = headers,
            .header_count = 2,
            .has_body = true,
            .body = buf_str(&body),
            // A repeat after a lost answer is dropped by its event ID, so it is safe to resend.
            .replay = netclient_replay_idempotent,
            .cancel = cancel,
        };
        struct netclient_response *resp = nullptr;
        struct netclient_error failed;
        enum status sent = feed_ntfy_send(client, &req, &resp, &failed);
        buf_drop(&body);
        if (sent != status_ok) {
            error_set(err, "%.*s", FEED_S(netclient_error_text(&failed)));
            result = status_failed;
            break;
        }
        struct netclient_error read_failed;
        enum status read = drain(resp, (uint64_t)1024 * 1024, &read_failed);
        uint16_t status = netclient_response_status(resp);
        if (status < 200 || status >= 300) {
            error_set(err, "ntfy answered %.*s", FEED_S(netclient_response_status_line(resp)));
            netclient_response_free(resp);
            result = status_failed;
            break;
        }
        netclient_response_free(resp);
        if (read != status_ok) {
            error_set(err, "%.*s", FEED_S(netclient_error_text(&read_failed)));
            result = status_failed;
            break;
        }
        drop_first(&s->queue.value);
        if (save_outbox(c, s, err) != status_ok) {
            result = status_failed;
            break;
        }
    }
    memset(auth.ptr, 0, auth.len);
    buf_drop(&auth);
    buf_drop(&url);
    return result;
}

enum status feed_flush(struct netclient_cancel *cancel, const struct feed_config *c, struct error *err) {
    struct platform_file lock;
    if (feed_lock_outbox(c->dir, &lock, err) != status_ok) {
        return status_failed;
    }
    struct feed_pending s;
    if (read_outbox(c, &s, err) != status_ok) {
        feed_unlock_outbox(&lock);
        return status_failed;
    }
    enum status result = status_ok;
    if (s.queue.value.len > 0) {
        struct error why;
        result = send(cancel, c, &s, &why);
        if (result == status_ok && s.queue.value.len > 0) {
            error_set(&why, "sent %d this run, the most one run sends", FEED_SEND_LIMIT);
            result = status_failed;
        }
        if (result != status_ok) {
            if (s.queue.value.len > 0) {
                struct buf w;
                buf_init(&w, alloc_heap());
                feed_waiting(s.queue.value.items, s.queue.value.len, platform_unix_ns(), &w);
                error_set(err, "%.*s: %s", FEED_S(buf_str(&w)), why.text);
                buf_drop(&w);
            } else {
                *err = why;
            }
        }
    }
    decl_drop(&feed_pending_decl, &s);
    feed_unlock_outbox(&lock);
    return result;
}

enum status feed_publish(struct netclient_cancel *cancel, const struct feed_config *c,
                         const struct feed_event *events, size_t count, struct error *err) {
    struct error queued_err, sent_err;
    enum status queued = feed_enqueue(c, events, count, &queued_err);
    enum status sent = feed_flush(cancel, c, &sent_err);
    if (queued == status_ok && sent == status_ok) {
        return status_ok;
    }
    if (queued != status_ok && sent != status_ok) {
        error_set(err, "%s\n%s", queued_err.text, sent_err.text);
    } else {
        *err = queued != status_ok ? queued_err : sent_err;
    }
    return status_failed;
}
