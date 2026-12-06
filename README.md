# feed-client

> A library of [ordos](https://forgejo.romaine.life/ordos/ordos): ordos is its first consumer,
> and what ordos needs decides a change here. Repositories outside ordos use it too, from
> `forgejo.romaine.life/ordos/feed-client`; what they need comes second.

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

```text
require forgejo.romaine.life/ordos/feed-client v0.1.0
```

```go
import feed "forgejo.romaine.life/ordos/feed-client"
```

### Rust

The crate in `rust/` (library name `feed`) takes the Go package over a part at a time, each
part compared with the Go before it lands
([ATT-90](https://openproject.home.romaine.life/wp/ATT-90),
[ATT-52](https://openproject.home.romaine.life/wp/ATT-52)); the Go package stays until its last
Go user has converted. It holds all of it:

- The dispatch: `Event` and `Subject` (read and written through
  [gojson](https://forgejo.romaine.life/ordos/gojson) as Go does, optional fields left out
  when empty), `Event::canonical`, `valid`, `sentence`, `badge`, `vocabulary`, `is_release`,
  `ACTIONS`, `SUBJECTS`, `SCHEMA`, `KEEP_DAYS`.
- The outbox: `Config`, `enqueue`, `flush`, `publish`, `MAX_EVENTS`, sending through
  [netclient](https://forgejo.romaine.life/ordos/netclient) (`Config::http`, or its
  shared client), every failure worded as the Go's (`Error`), file failures as Go's `os`
  package words them, and its file calls Go's own ([goos](https://forgejo.romaine.life/ordos/goos)). Its lock is the Go package's, so a Go and a
  Rust producer can share one outbox.
- The follower: `Stream` (its callbacks run on the reading thread) and `follow`, with
  `Message`. `flush`, `publish`, `Stream::read` and `follow` take a `Cancel` (netclient's,
  re-exported) where the Go takes a context; `follow`'s clock gives a
  [gotime](https://forgejo.romaine.life/ordos/gotime) `Time`.

```toml
feed-client = { git = "https://forgejo.romaine.life/ordos/feed-client", tag = "<the latest release tag>" }
```

```rust
let c = feed::Config { dir: outbox_dir, url: "https://ntfy.home.romaine.life".into(),
    topic: "activity".into(), token_file, http: None };
feed::publish(&feed::Cancel::new(), &c, &[event])?;
```

## Testing

`go test ./...`, against `httptest` servers and temporary folders, and `cargo test`, which
carries the Go tests of each part over.

Where the crate differs from the Go, all of it netclient's wording or its taking header values
as text:

- a token file holding a byte that isn't UTF-8: Go sends the byte, the crate sends U+FFFD;
- a connection closed after a 1xx answer: Go says `net/http: HTTP/1.x transport connection
  broken: unexpected EOF`, netclient `EOF`;
- a malformed status line, a malformed chunk, and a URL with no scheme are worded as hyper and
  the url crate word them.

## Shipping

A library: the `release-module` topic in
[pipeline-templates](https://forgejo.romaine.life/romaine-life/pipeline-templates)' `fleet.json`
tags each merge that changes the code, and every fleet repository whose `go.mod` requires it
gets a take-up. Forgejo pushes it to its public GitHub copy, which `proxy.golang.org` serves to
builds outside CI.
