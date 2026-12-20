# feed-client

> A library of [ordos](https://forgejo.romaine.life/ix/ix): ordos is its consumer, and what ordos needs decides a
> change here.

The house's `at.activity/v1` dispatch in C (`include/feed.h`): the dispatch, its vocabulary and its rules, for ix/feed's
Switchyard (the feed viewer). It reaches no ntfy, and nothing here publishes anywhere: ix reaches no outside system
while it runs (kb absorbed-systems-during-genesis), and the Switchyard puts the world's errors on the house's records
and follows them there.

The repository is `feed-client` because `feed` is the feed viewer's.

What went (SES-1020), all in this repository's history:

- The Go package `feed` (the dispatch as Go had it, the durable outbox that published dispatches to an ntfy topic,
  and the follower of a topic's live stream). Its last state is the commit before the one that removed it; its tags
  stay where they are.
- The C outbox's sends (`feed_enqueue`, `feed_flush`, `feed_publish`), the stream's follower (`feed_stream_read`,
  `feed_follow`) and feed-client's door to ntfy.
- ntfy's and Forgejo's shapes, which no part used: an ntfy stream's line (`struct feed_message`) and the test for
  Forgejo announcing a release (`feed_is_release`).
- The Rust crate, up to the port to C.

It was at-home-tools' `feed` package until shared packages got repositories of their own
([AGT-85](https://openproject.home.romaine.life/wp/AGT-85),
[AHT-258](https://openproject.home.romaine.life/wp/AHT-258)).

## Using it

`include/feed.h`, a component of the ix world ([ORD-167](https://openproject.home.romaine.life/wp/ORD-167),
[ORD-222](https://openproject.home.romaine.life/wp/ORD-222)). A world component builds it in through ix/builder,
beside ix/base, ix/decl, ix/gotext and ix/platform:

```c
#include "feed.h"

struct feed_event e = {0}; // its strings are struct bufs, filled with buf_put
// ...
feed_event_canonical(&e);
struct error why;
if (feed_event_valid(&e, &why) != status_ok) {
    // why.text: the Go package's words
}
decl_drop(&feed_event_decl, &e);
```

| Rust | C |
| --- | --- |
| `Event`, `Subject` | `struct feed_event`, `struct feed_subject` (decl records, `feed_event_decl` and the rest, read as Go read them and given back with `decl_drop`) |
| `e.canonical()`, `e.valid()`, `e.sentence()` | `feed_event_canonical(&e)`, `feed_event_valid(&e, &why)`, `feed_event_sentence(&e, &out)` |
| `badge`, `vocabulary` | `feed_badge`, `feed_vocabulary` |
| `ACTIONS`, `SUBJECTS` | `feed_actions[]`, `feed_subject_types[]` (by key), `feed_action_of`, `feed_subject_type_of` |
| `SCHEMA`, `KEEP_DAYS`, `MAX_EVENTS` | `FEED_SCHEMA`, `FEED_KEEP_DAYS`, `FEED_MAX_EVENTS` |

The event's JSON is written as Go's `json.Marshal` writes it (`feed_event_json`): its fields in
order, the empty optional ones left out, and `<`, `>`, `&`, U+2028 and U+2029 escaped, so an ID
(the first 16 bytes of the JSON's SHA-256, ix/base's) is the one the Go package gave.

## Testing

The C has no tests of its own; ix/feed's exercise it.

Where the C differs from the Go package it was ported from:

- JSON is read with [decl](https://forgejo.romaine.life/ix/decl): keys match exactly where Go's match in any case,
  and a wrongly typed value fails the read;
- an unknown action's badge upper-cases ASCII's letters only (Go's `strings.ToUpper` maps every
  cased letter); `Valid`'s quoting takes a code point Unicode hasn't assigned as printable;
- canonical text turns a byte that isn't UTF-8 into U+FFFD in the event itself (Go keeps the byte
  and writes U+FFFD only in the JSON, so the ID is the same).

## Shipping

The C is built into ix.exe by the world (kb c-world-birth-playbook), not taken by tag.
