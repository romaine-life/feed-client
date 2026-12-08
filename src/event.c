// The at.activity/v1 dispatch and its vocabulary (Go's event.go and schema.go).
#include <psa/crypto.h>
#include <string.h>

#include "internal.h"
#include "platform/core.h"

DECL_DESCRIBE(feed_subject, FEED_SUBJECT, .defaulted = true, .null_empty = true);
DECL_DESCRIBE(feed_event, FEED_EVENT, .defaulted = true, .null_empty = true);
DECL_DESCRIBE(feed_message, FEED_MESSAGE, .defaulted = true, .null_empty = true);
DECL_DESCRIBE(feed_pending, FEED_PENDING, .defaulted = true, .null_empty = true);

// By key, as the Go's map is listed and looked up.
const struct feed_action feed_actions[] = {
    {"added", "[+] ADDED", "Added {s}"},
    {"applied", "[o] APPLIED", "Applied {s}"},
    {"cleared", "[o] CLEARED", "{s} cleared its waiting work"},
    {"cloned", "[+] CLONED", "Cloned {s}"},
    {"closed", "[x] CLOSED", "Closed {s}"},
    {"created", "[+] CREATED", "Created {s}"},
    {"edited", "[>] EDITED", "Edited {s}"},
    {"failed", "[!] FAILED", "{s} failed"},
    {"installed", "[+] INSTALLED", "Installed {s}"},
    {"mapped", "[>] MAPPED", "Mapped {s}"},
    {"merged", "[Y] MERGED", "Merged {s}"},
    {"moved", "[>] MOVED", "Moved {s}"},
    {"opened", "[+] OPENED", "Opened {s}"},
    {"proven", "[o] PROVEN", "{s} proved its boot"},
    {"published", "[^] PUBLISHED", "Published {s}"},
    {"pulled", "[v] PULLED", "Pulled new commits into {s}"},
    {"pushed", "[>] PUSHED", "Pushed new commits to {s}"},
    {"recovered", "[o] RECOVERED", "{s} recovered"},
    {"registered", "[>] REGISTERED", "Registered {s}"},
    {"removed", "[-] REMOVED", "Removed {s}"},
    {"reopened", "[<] REOPENED", "Reopened {s}"},
    {"restarted", "[>] RESTARTED", "Restarted {s}"},
    {"set", "[>] SET", "Set {s}"},
    {"started", "[>] STARTED", "Started {s}"},
    {"stopped", "[-] STOPPED", "Stopped {s}"},
    {"updated", "[>] UPDATED", "Updated {s}"},
    {"upgraded", "[^] UPGRADED", "Upgraded {s}"},
    {"waiting", "[~] WAITING", "{s} is waiting"},
};
const size_t feed_action_count = sizeof feed_actions / sizeof feed_actions[0];

const struct feed_subject_type feed_subject_types[] = {
    // at-update's app execution aliases, which run an app's programs off PATH (AU-7).
    {"app-aliases", "app aliases"},
    {"audit-policy", "audit policy"},
    {"checkout", "checkout"},
    {"claude-sessions", "Claude sessions"},
    {"credential", "credential"},
    {"disk", "disk"},
    {"dispatch", ""},
    {"drive", "drive"},
    {"environment", "environment variable"},
    {"event-log", "event log"},
    {"file", "file"},
    {"group", "group"},
    {"machine", ""},
    {"package", "package"},
    {"program", "program"},
    {"pull-request", "pull request"},
    {"release", "release"},
    {"repository", "repository"},
    // The world, ordos (ATT-55): at-update pushes his world's environment and moves it onto a new
    // build, and the move restarts its roles.
    {"role", "role"},
    {"scheduled-task", "scheduled task"},
    {"service", "service"},
    {"settings", "settings"},
    {"skill", "skill"},
    {"terminal", "terminal"},
    {"ticket", "ticket"},
    {"tmux-server", "tmux server"},
    {"tool", "tool"},
    {"world", "world"},
};
const size_t feed_subject_type_count = sizeof feed_subject_types / sizeof feed_subject_types[0];

const struct feed_action *feed_action_of(str key) {
    for (size_t i = 0; i < feed_action_count; i++) {
        if (str_eq(str_from(feed_actions[i].key), key)) {
            return &feed_actions[i];
        }
    }
    return nullptr;
}

const struct feed_subject_type *feed_subject_type_of(str key) {
    for (size_t i = 0; i < feed_subject_type_count; i++) {
        if (str_eq(str_from(feed_subject_types[i].key), key)) {
            return &feed_subject_types[i];
        }
    }
    return nullptr;
}

// ---- Runes

uint32_t feed_next_rune(str s, size_t *at) {
    size_t i = *at;
    unsigned char b0 = (unsigned char)s.ptr[i];
    if (b0 < 0x80) {
        *at = i + 1;
        return b0;
    }
    size_t n;
    uint32_t r, least;
    if (b0 >= 0xC2 && b0 <= 0xDF) {
        n = 2;
        r = b0 & 0x1Fu;
        least = 0x80;
    } else if (b0 >= 0xE0 && b0 <= 0xEF) {
        n = 3;
        r = b0 & 0x0Fu;
        least = 0x800;
    } else if (b0 >= 0xF0 && b0 <= 0xF4) {
        n = 4;
        r = b0 & 0x07u;
        least = 0x10000;
    } else {
        *at = i + 1;
        return 0xFFFD;
    }
    if (i + n > s.len) {
        *at = i + 1;
        return 0xFFFD;
    }
    for (size_t k = 1; k < n; k++) {
        unsigned char b = (unsigned char)s.ptr[i + k];
        if ((b & 0xC0) != 0x80) {
            *at = i + 1;
            return 0xFFFD;
        }
        r = (r << 6) | (b & 0x3Fu);
    }
    if (r < least || r > 0x10FFFF || (r >= 0xD800 && r <= 0xDFFF)) {
        *at = i + 1;
        return 0xFFFD;
    }
    *at = i + n;
    return r;
}

void feed_put_rune(struct buf *out, uint32_t r) {
    if (r < 0x80) {
        buf_put_byte(out, (char)r);
    } else if (r < 0x800) {
        buf_put_byte(out, (char)(0xC0 | (r >> 6)));
        buf_put_byte(out, (char)(0x80 | (r & 0x3F)));
    } else if (r < 0x10000) {
        buf_put_byte(out, (char)(0xE0 | (r >> 12)));
        buf_put_byte(out, (char)(0x80 | ((r >> 6) & 0x3F)));
        buf_put_byte(out, (char)(0x80 | (r & 0x3F)));
    } else {
        buf_put_byte(out, (char)(0xF0 | (r >> 18)));
        buf_put_byte(out, (char)(0x80 | ((r >> 12) & 0x3F)));
        buf_put_byte(out, (char)(0x80 | ((r >> 6) & 0x3F)));
        buf_put_byte(out, (char)(0x80 | (r & 0x3F)));
    }
}

// Unicode's control characters (Cc), as Rust's char::is_control.
static bool is_control(uint32_t r) {
    return r < 0x20 || (r >= 0x7F && r <= 0x9F);
}

// Unicode's White_Space, as Rust's char::is_whitespace and Go's unicode.IsSpace.
static bool is_space(uint32_t r) {
    switch (r) {
    case '\t':
    case '\n':
    case '\v':
    case '\f':
    case '\r':
    case ' ':
    case 0x85:
    case 0xA0:
    case 0x1680:
    case 0x2028:
    case 0x2029:
    case 0x202F:
    case 0x205F:
    case 0x3000:
        return true;
    default:
        return r >= 0x2000 && r <= 0x200A;
    }
}

// Go's `clean`: control characters become spaces, and runs of white space one space, none at the
// ends, so provider text never writes terminal escapes; a byte that isn't UTF-8 becomes U+FFFD, as
// Go's encoder would write it.
static void clean(struct buf *field) {
    struct buf out;
    buf_init(&out, alloc_heap());
    str s = buf_str(field);
    bool gap = false;
    size_t at = 0;
    while (at < s.len) {
        uint32_t r = feed_next_rune(s, &at);
        if (is_control(r) || is_space(r)) {
            gap = out.len > 0;
            continue;
        }
        if (gap) {
            buf_put_byte(&out, ' ');
            gap = false;
        }
        feed_put_rune(&out, r);
    }
    buf_drop(field);
    *field = out;
}

// ---- Go's text

void feed_go_json(str in, struct buf *out) {
    for (size_t i = 0; i < in.len; i++) {
        unsigned char b = (unsigned char)in.ptr[i];
        if (b == '<' || b == '>' || b == '&') {
            buf_format(out, "\\u00%02x", b);
        } else if (b == 0xE2 && i + 2 < in.len && (unsigned char)in.ptr[i + 1] == 0x80 &&
                   ((unsigned char)in.ptr[i + 2] == 0xA8 || (unsigned char)in.ptr[i + 2] == 0xA9)) {
            buf_put(out, (unsigned char)in.ptr[i + 2] == 0xA8 ? STR("\\u2028") : STR("\\u2029"));
            i += 2;
        } else {
            buf_put_byte(out, (char)b);
        }
    }
}

// Whether Go's strconv.IsPrint holds for a rune past ASCII: letters, marks, numbers, punctuation
// and symbols. Unicode's spaces, format characters, private use and the noncharacters aren't; a
// code point Unicode hasn't assigned is taken as printable (Go's tables know which those are).
static bool printable(uint32_t r) {
    if (r <= 0xA0 || r == 0xAD || r == 0x1680 || r == 0x061C || r == 0x06DD || r == 0x070F || r == 0x180E ||
        r == 0xFEFF) {
        return false;
    }
    if ((r >= 0x0600 && r <= 0x0605) || (r >= 0x2000 && r <= 0x200F) || (r >= 0x2028 && r <= 0x202F) ||
        (r >= 0x205F && r <= 0x206F) || r == 0x3000 || (r >= 0xD800 && r <= 0xF8FF) ||
        (r >= 0xFDD0 && r <= 0xFDEF) || (r >= 0xFFF9 && r <= 0xFFFB) || (r & 0xFFFE) == 0xFFFE ||
        r >= 0xF0000 || (r >= 0xE0000 && r <= 0xE007F)) {
        return false;
    }
    return true;
}

void feed_go_quote(str s, struct buf *out) {
    buf_put_byte(out, '"');
    size_t at = 0;
    while (at < s.len) {
        size_t from = at;
        uint32_t r = feed_next_rune(s, &at);
        if (r == 0xFFFD && at == from + 1 && (unsigned char)s.ptr[from] >= 0x80) {
            buf_format(out, "\\x%02x", (unsigned char)s.ptr[from]);
            continue;
        }
        if (r == '"' || r == '\\') {
            buf_put_byte(out, '\\');
            buf_put_byte(out, (char)r);
        } else if (r >= 0x20 && r < 0x7F) {
            buf_put_byte(out, (char)r);
        } else if (r >= 0x80 && printable(r)) {
            feed_put_rune(out, r);
        } else if (r == '\a') {
            buf_put(out, STR("\\a"));
        } else if (r == '\b') {
            buf_put(out, STR("\\b"));
        } else if (r == '\f') {
            buf_put(out, STR("\\f"));
        } else if (r == '\n') {
            buf_put(out, STR("\\n"));
        } else if (r == '\r') {
            buf_put(out, STR("\\r"));
        } else if (r == '\t') {
            buf_put(out, STR("\\t"));
        } else if (r == '\v') {
            buf_put(out, STR("\\v"));
        } else if (r < ' ' || r == 0x7F) {
            buf_format(out, "\\x%02x", (unsigned)r);
        } else if (r < 0x10000) {
            buf_format(out, "\\u%04x", (unsigned)r);
        } else {
            buf_format(out, "\\U%08x", (unsigned)r);
        }
    }
    buf_put_byte(out, '"');
}

// Go's fmtFrac: v's last prec digits written before b[*w] as a fraction, its trailing zeros (and a
// fraction of none) left out; v keeps what is left.
static void put_frac(char *b, size_t *w, uint64_t *v, int prec) {
    bool print = false;
    for (int k = 0; k < prec; k++) {
        uint64_t digit = *v % 10;
        print = print || digit != 0;
        if (print) {
            b[--*w] = (char)('0' + digit);
        }
        *v /= 10;
    }
    if (print) {
        b[--*w] = '.';
    }
}

// Go's fmtInt: v written before b[*w].
static void put_int(char *b, size_t *w, uint64_t v) {
    if (v == 0) {
        b[--*w] = '0';
    }
    for (; v > 0; v /= 10) {
        b[--*w] = (char)('0' + v % 10);
    }
}

void feed_duration_text(int64_t ns, struct buf *out) {
    // Go's Duration.format: the text is built from its end.
    char b[32];
    size_t w = sizeof b;
    bool neg = ns < 0;
    uint64_t u = neg ? 0 - (uint64_t)ns : (uint64_t)ns;
    if (u == 0) {
        buf_put(out, STR("0s"));
        return;
    }
    b[--w] = 's';
    if (u < 1'000'000'000) {
        int prec;
        if (u < 1'000) {
            prec = 0;
            b[--w] = 'n';
        } else if (u < 1'000'000) {
            prec = 3;
            b[--w] = (char)0xB5; // U+00B5, the micro sign
            b[--w] = (char)0xC2;
        } else {
            prec = 6;
            b[--w] = 'm';
        }
        put_frac(b, &w, &u, prec);
        put_int(b, &w, u);
    } else {
        put_frac(b, &w, &u, 9);
        put_int(b, &w, u % 60);
        u /= 60;
        if (u > 0) {
            b[--w] = 'm';
            put_int(b, &w, u % 60);
            u /= 60;
            if (u > 0) {
                b[--w] = 'h';
                put_int(b, &w, u);
            }
        }
    }
    if (neg) {
        b[--w] = '-';
    }
    buf_put(out, (str){&b[w], sizeof b - w});
}

// ---- The event

static void copy_text(struct buf *to, const struct buf *from) {
    buf_init(to, alloc_heap());
    buf_put(to, buf_str(from));
}

void feed_event_copy(const struct feed_event *from, struct feed_event *to) {
    *to = (struct feed_event){
        .time = from->time,
        .closed = {from->closed.some, from->closed.value},
        .revision = from->revision,
    };
    copy_text(&to->schema, &from->schema);
    copy_text(&to->id, &from->id);
    copy_text(&to->source, &from->source);
    copy_text(&to->action, &from->action);
    copy_text(&to->subject.type, &from->subject.type);
    copy_text(&to->subject.name, &from->subject.name);
    copy_text(&to->key, &from->key);
    copy_text(&to->from, &from->from);
    copy_text(&to->to, &from->to);
    copy_text(&to->reason, &from->reason);
    copy_text(&to->actor, &from->actor);
    copy_text(&to->url, &from->url);
    copy_text(&to->machine, &from->machine);
    copy_text(&to->resource, &from->resource);
}

void feed_event_json(const struct feed_event *e, struct buf *out) {
    struct buf serde;
    buf_init(&serde, alloc_heap());
    decl_json_write(&feed_event_decl, e, decl_json_compact, &serde);
    feed_go_json(buf_str(&serde), out);
    buf_drop(&serde);
}

// SHA-256 of text, through mbedTLS's PSA API, which netclient readies first.
static void sha256(str text, uint8_t hash[32]) {
    struct error err;
    if (netclient_crypto_start(&err) != status_ok) {
        fault("feed: %s", err.text);
    }
    size_t len = 0;
    psa_status_t done = psa_hash_compute(PSA_ALG_SHA_256, (const uint8_t *)text.ptr, text.len, hash, 32, &len);
    if (done != PSA_SUCCESS || len != 32) {
        fault("feed: psa_hash_compute: %d", (int)done);
    }
}

void feed_event_canonical_at_time(struct feed_event *e) {
    if (e->schema.len == 0) {
        buf_drop(&e->schema);
        buf_init(&e->schema, alloc_heap());
        buf_put(&e->schema, STR(FEED_SCHEMA));
    }
    struct buf *fields[] = {
        &e->source, &e->action, &e->subject.type, &e->subject.name, &e->key,      &e->from,     &e->to,
        &e->reason, &e->actor,  &e->url,          &e->machine,      &e->resource, &e->id,
    };
    for (size_t i = 0; i < sizeof fields / sizeof fields[0]; i++) {
        clean(fields[i]);
    }
    if (e->id.len == 0) {
        struct buf json;
        buf_init(&json, alloc_heap());
        feed_event_json(e, &json);
        uint8_t hash[32];
        sha256(buf_str(&json), hash);
        buf_drop(&json);
        for (size_t i = 0; i < 16; i++) {
            buf_format(&e->id, "%02x", hash[i]);
        }
    }
}

void feed_event_canonical(struct feed_event *e) {
    if (e->time == 0) {
        e->time = platform_unix_ns() / 1'000'000'000;
    }
    feed_event_canonical_at_time(e);
}

enum status feed_event_valid(const struct feed_event *e, struct error *why) {
    if (!str_eq(buf_str(&e->schema), STR(FEED_SCHEMA))) {
        struct buf q;
        buf_init(&q, alloc_heap());
        feed_go_quote(buf_str(&e->schema), &q);
        error_set(why, "uses format %.*s; this viewer reads " FEED_SCHEMA, FEED_S(buf_str(&q)));
        buf_drop(&q);
        return status_failed;
    }
    if (e->source.len == 0) {
        error_set(why, "names no source");
        return status_failed;
    }
    if (e->subject.name.len == 0) {
        error_set(why, "names no subject");
        return status_failed;
    }
    const char *unknown = nullptr;
    str word = {};
    if (feed_action_of(buf_str(&e->action)) == nullptr) {
        unknown = "action";
        word = buf_str(&e->action);
    } else if (feed_subject_type_of(buf_str(&e->subject.type)) == nullptr) {
        unknown = "subject type";
        word = buf_str(&e->subject.type);
    }
    if (unknown != nullptr) {
        struct buf q;
        buf_init(&q, alloc_heap());
        feed_go_quote(word, &q);
        error_set(why, "has unknown %s %.*s", unknown, FEED_S(buf_str(&q)));
        buf_drop(&q);
        return status_failed;
    }
    return status_ok;
}

static str noun(const struct feed_event *e) {
    const struct feed_subject_type *t = feed_subject_type_of(buf_str(&e->subject.type));
    return t == nullptr ? STR("") : str_from(t->noun);
}

// Go's strings.TrimSpace, appended to out.
static void put_trimmed(struct buf *out, str s) {
    size_t start = 0;
    while (start < s.len) {
        size_t at = start;
        if (!is_space(feed_next_rune(s, &at))) {
            break;
        }
        start = at;
    }
    size_t end = s.len;
    while (end > start) {
        // The rune that ends at end: back over its continuation bytes.
        size_t from = end - 1;
        while (from > start && end - from < 4 && ((unsigned char)s.ptr[from] & 0xC0) == 0x80) {
            from--;
        }
        size_t at = from;
        uint32_t r = feed_next_rune(s, &at);
        if (at != end || !is_space(r)) {
            break;
        }
        end = from;
    }
    buf_put(out, str_slice(s, start, end - start));
}

void feed_event_subject_text(const struct feed_event *e, struct buf *out) {
    struct buf first, second;
    buf_init(&first, alloc_heap());
    buf_init(&second, alloc_heap());
    buf_put(&first, noun(e));
    buf_put_byte(&first, ' ');
    buf_put(&first, buf_str(&e->key));
    put_trimmed(&second, buf_str(&first));
    if (e->key.len > 0) {
        buf_put_byte(&second, ':');
    }
    buf_put_byte(&second, ' ');
    buf_put(&second, buf_str(&e->subject.name));
    put_trimmed(out, buf_str(&second));
    buf_drop(&first);
    buf_drop(&second);
}

void feed_event_sentence(const struct feed_event *e, struct buf *out) {
    const struct feed_action *a = feed_action_of(buf_str(&e->action));
    str phrase = a == nullptr ? STR("") : str_from(a->phrase);
    size_t start = out->len;
    size_t at = str_find(phrase, STR("{s}"));
    if (at < phrase.len) {
        buf_put(out, str_slice(phrase, 0, at));
        feed_event_subject_text(e, out);
        buf_put(out, str_slice(phrase, at + 3, phrase.len - at - 3));
    } else {
        buf_put(out, phrase);
    }
    if (str_starts_with(phrase, STR("{s}")) && noun(e).len > 0 && out->len > start) {
        // Go upper-cases the first byte; it is the noun's, which is ASCII.
        char c = out->ptr[start];
        if (c >= 'a' && c <= 'z') {
            out->ptr[start] = (char)(c - 'a' + 'A');
        }
    }
    if (e->from.len > 0 && e->to.len > 0) {
        buf_format(out, " from %.*s to %.*s", FEED_S(buf_str(&e->from)), FEED_S(buf_str(&e->to)));
    } else if (e->to.len > 0) {
        buf_format(out, " to %.*s", FEED_S(buf_str(&e->to)));
    }
    if (e->machine.len > 0 &&
        !(str_eq(buf_str(&e->subject.type), STR("machine")) && str_eq(buf_str(&e->subject.name), buf_str(&e->machine)))) {
        buf_format(out, " on %.*s", FEED_S(buf_str(&e->machine)));
    }
}

void feed_badge(str action, struct buf *out) {
    const struct feed_action *a = feed_action_of(action);
    if (a != nullptr) {
        buf_put(out, str_from(a->badge));
        return;
    }
    buf_put(out, STR("[?] "));
    // ASCII's letters only: Go's strings.ToUpper maps every cased letter.
    for (size_t i = 0; i < action.len; i++) {
        char c = action.ptr[i];
        buf_put_byte(out, c >= 'a' && c <= 'z' ? (char)(c - 'a' + 'A') : c);
    }
}

void feed_vocabulary(struct buf *out) {
    buf_put(out, STR(FEED_SCHEMA "\n\nactions:\n"));
    for (size_t i = 0; i < feed_action_count; i++) {
        buf_format(out, "  %-11s %s\n", feed_actions[i].key, feed_actions[i].phrase);
    }
    buf_put(out, STR("\nsubject types:\n"));
    for (size_t i = 0; i < feed_subject_type_count; i++) {
        buf_format(out, "  %s\n", feed_subject_types[i].key);
    }
}

bool feed_is_release(str message, str repo) {
    struct feed_event e = {};
    struct error err;
    if (decl_json_read(&feed_event_decl, message, &e, alloc_heap(), &err) != status_ok) {
        return false;
    }
    struct buf prefix;
    buf_init(&prefix, alloc_heap());
    buf_put(&prefix, repo);
    buf_put_byte(&prefix, ' ');
    bool is = str_eq(buf_str(&e.source), STR("forgejo")) && !str_eq(buf_str(&e.action), STR("removed")) &&
              str_eq(buf_str(&e.subject.type), STR("release")) &&
              str_starts_with(buf_str(&e.subject.name), buf_str(&prefix));
    buf_drop(&prefix);
    decl_drop(&feed_event_decl, &e);
    return is;
}
