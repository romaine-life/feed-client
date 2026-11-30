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

## Testing

`go test ./...`, against `httptest` servers and temporary folders.

## Shipping

A library: the `release-module` topic in
[pipeline-templates](https://forgejo.romaine.life/romaine-life/pipeline-templates)' `fleet.json`
tags each merge that changes the code, and every fleet repository whose `go.mod` requires it
gets a take-up. Forgejo pushes it to its public GitHub copy, which `proxy.golang.org` serves to
builds outside CI.
