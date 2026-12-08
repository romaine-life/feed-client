# feed-client

> A library of [ordos](https://forgejo.romaine.life/ix/ix): ordos is its first consumer,
> and what ordos needs decides a change here. Repositories outside ordos use it too, from
> `forgejo.romaine.life/ix/feed-client`; what they need comes second.

What a program needs to take part in the estate's ntfy feeds: the `at.activity/v1` dispatch (`Event`,
its vocabulary and its rules), the durable outbox that publishes dispatches to a topic (`Config`,
`Publish`), and the follower that reads a topic's live stream and reconnects (`Stream`, `Follow`).
homesvc, the feed viewer, at-update, home-sync and the avatars service use it.

The package is still named `feed`; the repository is `feed-client` because `feed` is the feed
viewer's.

It was at-home-tools' `feed` package until shared packages got repositories of their own
([AGT-85](https://openproject.home.romaine.life/wp/AGT-85),
[AHT-258](https://openproject.home.romaine.life/wp/AHT-258)).

## Using it

**Go** (the package `feed`, for its Go users until they convert):

```text
require forgejo.romaine.life/ix/feed-client v0.1.0
```

```go
import feed "forgejo.romaine.life/ix/feed-client"
```

**C** (`include/feed.h`, a component of the ix world, [ORD-167](https://openproject.home.romaine.life/wp/ORD-167),
[ORD-222](https://openproject.home.romaine.life/wp/ORD-222)). It replaced the Rust crate, which is in
this repository's history up to the port; the Go package stays beside it until its last Go user
has converted ([ORD-122](https://openproject.home.romaine.life/wp/ORD-122)). A world component builds it in
through Ammon, beside ix/base, ix/decl, ix/netclient and ix/platform:

```c
#include "feed.h"

struct feed_config c = {
    .dir = outbox_dir,
    .url = STR("https://ntfy.home.romaine.life"),
    .topic = STR("activity"),
    .token_file = token_file,
};
struct feed_event e = {0}; // its strings are struct bufs, filled with buf_put
// ...
struct error err;
if (feed_publish(nullptr, &c, &e, 1, &err) != status_ok) {
    // err.text: the Go's words, both errors on their own lines
}
decl_drop(&feed_event_decl, &e);
```

| Rust | C |
| --- | --- |
| `Event`, `Subject`, `Message` | `struct feed_event`, `struct feed_subject`, `struct feed_message` (decl records, `feed_event_decl` and the rest, read as Go reads them and given back with `decl_drop`) |
| `e.canonical()`, `e.valid()`, `e.sentence()` | `feed_event_canonical(&e)`, `feed_event_valid(&e, &why)`, `feed_event_sentence(&e, &out)` |
| `badge`, `vocabulary`, `is_release` | `feed_badge`, `feed_vocabulary`, `feed_is_release` |
| `ACTIONS`, `SUBJECTS` | `feed_actions[]`, `feed_subject_types[]` (by key), `feed_action_of`, `feed_subject_type_of` |
| `SCHEMA`, `KEEP_DAYS`, `MAX_EVENTS`, `OUTBOX_CHANNEL` | `FEED_SCHEMA`, `FEED_KEEP_DAYS`, `FEED_MAX_EVENTS`, `FEED_OUTBOX_CHANNEL` |
| `Config { http: None, told: None, .. }` | `struct feed_config` (`http` nullptr is netclient's shared client; `told` and `told_ctx`) |
| `enqueue`, `flush`, `publish`, `Error` | `feed_enqueue`, `feed_flush`, `feed_publish`, a `struct error` worded as the Go's |
| `Stream { opened, message, heard, unreadable, .. }.read(&cancel)` | `struct feed_stream` (function pointers given its `ctx`), `feed_stream_read(&s, cancel, &why)` |
| `follow(&cancel, now, retry_most, connect, failed)` | `feed_follow(cancel, retry_most_ms, connect, failed, ctx)`, on the monotonic clock |
| a `Cancel` | netclient's `struct netclient_cancel *`; nullptr where a call never needs to end early |

The event's JSON is written as Go's `json.Marshal` writes it (`feed_event_json`): its fields in
order, the empty optional ones left out, and `<`, `>`, `&`, U+2028 and U+2029 escaped, so an ID
(the first 16 bytes of the JSON's SHA-256, through mbedTLS's PSA, which
`netclient_crypto_start` readies) is the Go's. The outbox file and its lock (`outbox.lock`) are
the Go package's, so a Go and a C producer can share one outbox.

## Testing

`go test ./...` for the Go package, against `httptest` servers and temporary folders, and for the C:

```sh
ammon . --name ix/feed-client --with ix/base=<checkout> --with ix/decl=<checkout>     --with ix/netclient=<checkout> --with ix/platform=<checkout> --with ix/logline=<checkout>     --with ix/pcre2-world=<checkout> --outside <ix/ix checkout>/release/outside.pin
```

`test/feed_test.c` carries the Rust's tests (the Go package's tests of each part), against a
stand-in ntfy on a local port (`test/server.h`) and temporary folders.

Where the C differs from the Go:

- a file's failure is worded as ix/platform words it (`can't open <path>: ...`), not as Go's `os`
  package (`open <path>: ...`);
- JSON is read with [decl](https://forgejo.romaine.life/ix/decl): a line of the stream that isn't
  JSON reaches `unreadable` with decl's words, keys match exactly where Go's match in any case,
  and a wrongly typed value fails the read;
- an unknown action's badge upper-cases ASCII's letters only (Go's `strings.ToUpper` maps every
  cased letter); `Valid`'s quoting takes a code point Unicode hasn't assigned as printable;
- canonical text turns a byte that isn't UTF-8 into U+FFFD in the event itself (Go keeps the byte
  and writes U+FFFD only in the JSON, so the ID is the same);
- netclient's wording carries over, as in the Rust: a connection closed after a 1xx answer is
  `EOF`, and a malformed status line, chunk or URL is worded as curl's.

## Shipping

The C is built into ix.exe by the world (kb c-world-birth-playbook), not taken by tag. The Go
package's Go users take its existing tags until they convert.
