# feed-client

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
require forgejo.romaine.life/romaine-life/feed-client v0.1.0
```

```go
import feed "forgejo.romaine.life/romaine-life/feed-client"
```

### Rust

The crate in `rust/` (library name `feed`) takes the Go package over a part at a time, each
part compared with the Go before it lands
([ATT-90](https://openproject.home.romaine.life/wp/ATT-90),
[ATT-52](https://openproject.home.romaine.life/wp/ATT-52)); the Go package stays until its last
Go user has converted. Its first part is the dispatch: `Event` and `Subject` (read and written
through [gojson](https://forgejo.romaine.life/romaine-life/gojson) as Go does, optional fields
left out when empty), `Event::canonical`, `valid`, `sentence`, `badge`, `vocabulary`,
`is_release`, `ACTIONS`, `SUBJECTS`, `SCHEMA`, `KEEP_DAYS`. The outbox (`Enqueue`, `Flush`,
`Publish`) and the follower (`Stream`, `Follow`) come next.

```toml
feed-client = { git = "https://forgejo.romaine.life/romaine-life/feed-client", tag = "<the latest release tag>" }
```

## Testing

`go test ./...`, against `httptest` servers and temporary folders, and `cargo test`, which
carries the Go tests of each part over.

The comparison with Go runs only when `CMP_DIR` names a scratch folder: `go test -run
TestCompare .` writes generated dispatches and Go's answers there, and `cargo test compare --
--nocapture` checks the crate against them, printing the counts and every difference. On
2026-12-03 (Go 1.26.4): 21,341 cases (5,000 events made canonical and judged valid or not,
1,340 valid ones' sentences, 5,000 badges, 5,000 messages through `IsRelease`, the
vocabulary), with terminal escapes, Unicode spaces, non-ASCII actions and broken JSON among
them; every answer Go's.

## Shipping

A library: the `release-module` topic in
[pipeline-templates](https://forgejo.romaine.life/romaine-life/pipeline-templates)' `fleet.json`
tags each merge that changes the code, and every fleet repository whose `go.mod` requires it
gets a take-up. Forgejo pushes it to its public GitHub copy, which `proxy.golang.org` serves to
builds outside CI.
