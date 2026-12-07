# feed-client

> A library of [ordos](https://forgejo.romaine.life/ix/ix): ordos is its first consumer,
> and what ordos needs decides a change here. Repositories outside ordos use it too, from
> `forgejo.romaine.life/ix/feed-client`; what they need comes second.

What a program needs to take part in the estate's ntfy feeds: the `at.activity/v1` dispatch (`Event`,
its vocabulary and its rules), the durable outbox that publishes dispatches to a topic (`Config`,
`publish`), and the follower that reads a topic's live stream and reconnects (`Stream`, `follow`).
homesvc, the feed viewer, at-update, home-sync and the avatars service use it.

The crate's library is named `feed`; the repository is `feed-client` because `feed` is the feed
viewer's.

It was at-home-tools' `feed` package until shared packages got repositories of their own
([AGT-85](https://openproject.home.romaine.life/wp/AGT-85),
[AHT-258](https://openproject.home.romaine.life/wp/AHT-258)). A Rust crate, in `rust/`: the Go
package beside it went with [ORD-122](https://openproject.home.romaine.life/wp/ORD-122) once its
last Go user, avatars, was in Rust ([AVATARS-8](https://openproject.home.romaine.life/wp/AVATARS-8));
v0.1.14 is the last tag with it.

## Using it

```toml
feed-client = { git = "https://forgejo.romaine.life/ix/feed-client", tag = "<the latest release tag>" }
```

```rust
let c = feed::Config { dir: outbox_dir, url: "https://ntfy.home.romaine.life".into(),
    topic: "activity".into(), token_file, ..Default::default() };
feed::publish(&feed::Cancel::new(), &c, &[event])?;
```

It holds:

- The dispatch: `Event` and `Subject` (read and written through
  [gojson](https://forgejo.romaine.life/ix/gojson), optional fields left out when empty),
  `Event::canonical`, `valid`, `sentence`, `badge`, `vocabulary`, `is_release`, `ACTIONS`,
  `SUBJECTS`, `SCHEMA`, `KEEP_DAYS`.
- The outbox: `Config`, `enqueue`, `flush`, `publish`, `MAX_EVENTS`, sending through
  [netclient](https://forgejo.romaine.life/ix/netclient) (`Config::http`, or its shared
  client), every failure worded in its own `Error`, and its file calls through
  [goos](https://forgejo.romaine.life/ix/goos). One lock guards an outbox, so every producer
  on a machine can share it.
- The follower: `Stream` (its callbacks run on the reading thread) and `follow`, with
  `Message`. `flush`, `publish`, `Stream::read` and `follow` take a `Cancel` (netclient's,
  re-exported); `follow`'s clock gives a [gotime](https://forgejo.romaine.life/ix/gotime)
  `Time`.

## Testing

`cargo test`, against local servers and temporary folders.

## Shipping

A library of the world: anvil tests a change with the world's batch and tags it when it
lands; programs outside the world take it by that tag.
