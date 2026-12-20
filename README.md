# feed-client

> A library of [ordos](https://forgejo.romaine.life/ix/ix): ordos is its first consumer,
> and what ordos needs decides a change here. Repositories outside ordos use it too, from
> `forgejo.romaine.life/ix/feed-client`; what they need comes second.

The Go package gives what a program outside ix needs to take part in the estate's ntfy feeds: the
`at.activity/v1` dispatch (`Event`, its vocabulary and its rules), the durable outbox that publishes dispatches to a topic (`Config`,
`Publish`), and the follower that reads a topic's live stream and reconnects (`Stream`, `Follow`).
at-update, home-sync and the avatars service use it (and homesvc did, until it left ix on 2026-12-19); ix's C
(below) has the dispatch alone, for the feed viewer.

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
this repository's history up to the port. It is the dispatch alone, for ix/feed's Switchyard: it reaches no ntfy.
The outbox's sends (`feed_enqueue`, `feed_flush`, `feed_publish`), the stream's follower (`feed_stream_read`,
`feed_follow`) and feed-client's door to ntfy went (SES-1020), as ix reaches no outside system while it runs (kb
absorbed-systems-during-genesis): the Switchyard puts the world's errors on the house's records and follows them there.
The Go package beside it is for programs outside ix. A world component builds it in through ix/builder, beside
ix/base, ix/decl, ix/gotext and ix/platform:

```c
#include "feed.h"

struct feed_event e = {0}; // its strings are struct bufs, filled with buf_put
// ...
feed_event_canonical(&e);
struct error why;
if (feed_event_valid(&e, &why) != status_ok) {
    // why.text: the Go's words
}
decl_drop(&feed_event_decl, &e);
```

| Rust | C |
| --- | --- |
| `Event`, `Subject`, `Message` | `struct feed_event`, `struct feed_subject`, `struct feed_message` (decl records, `feed_event_decl` and the rest, read as Go reads them and given back with `decl_drop`) |
| `e.canonical()`, `e.valid()`, `e.sentence()` | `feed_event_canonical(&e)`, `feed_event_valid(&e, &why)`, `feed_event_sentence(&e, &out)` |
| `badge`, `vocabulary`, `is_release` | `feed_badge`, `feed_vocabulary`, `feed_is_release` |
| `ACTIONS`, `SUBJECTS` | `feed_actions[]`, `feed_subject_types[]` (by key), `feed_action_of`, `feed_subject_type_of` |
| `SCHEMA`, `KEEP_DAYS`, `MAX_EVENTS` | `FEED_SCHEMA`, `FEED_KEEP_DAYS`, `FEED_MAX_EVENTS` |

The event's JSON is written as Go's `json.Marshal` writes it (`feed_event_json`): its fields in
order, the empty optional ones left out, and `<`, `>`, `&`, U+2028 and U+2029 escaped, so an ID
(the first 16 bytes of the JSON's SHA-256, ix/base's) is the Go's.

## Testing

`go test ./...` for the Go package, against `httptest` servers and temporary folders. The C has no tests of its own;
ix/feed's exercise it.

Where the C differs from the Go:

- JSON is read with [decl](https://forgejo.romaine.life/ix/decl): keys match exactly where Go's match in any case,
  and a wrongly typed value fails the read;
- an unknown action's badge upper-cases ASCII's letters only (Go's `strings.ToUpper` maps every
  cased letter); `Valid`'s quoting takes a code point Unicode hasn't assigned as printable;
- canonical text turns a byte that isn't UTF-8 into U+FFFD in the event itself (Go keeps the byte
  and writes U+FFFD only in the JSON, so the ID is the same).

## Shipping

The C is built into ix.exe by the world (kb c-world-birth-playbook), not taken by tag. The Go
package's Go users take its existing tags until they convert.
