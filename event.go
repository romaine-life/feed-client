// Package feed is what a program outside at-home-tools needs to take part in the
// estate's ntfy feeds: the at.activity/v1 dispatch (Event, its vocabulary and its
// rules), the durable outbox that publishes dispatches to a topic (Config, Publish), and
// the follower that reads a topic's live stream and reconnects (Stream, Follow). homesvc
// and the Switchyard (internal/activity) use it, and so does the avatars service
// (nelsong6/avatars, AVATARS-6). docs/activity.md is the format.
package feed

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"
	"unicode"
)

// KeepDays is how long a dispatch is kept: ntfy's cache, the outbox's memory of what it
// sent, and the Switchyard's archive.
const KeepDays = 30

// Event is one at.activity/v1 dispatch.
type Event struct {
	Schema   string  `json:"schema"`
	ID       string  `json:"id"`
	Time     int64   `json:"time"`
	Source   string  `json:"source"`
	Action   string  `json:"action"`
	Subject  Subject `json:"subject"`
	Key      string  `json:"key,omitempty"`
	From     string  `json:"from,omitempty"`
	To       string  `json:"to,omitempty"`
	Reason   string  `json:"reason,omitempty"`
	Actor    string  `json:"actor,omitempty"`
	URL      string  `json:"url,omitempty"`
	Machine  string  `json:"machine,omitempty"`
	Resource string  `json:"resource,omitempty"`
	Closed   *bool   `json:"closed,omitempty"`
	Revision int     `json:"revision,omitempty"`
}

func (e Event) Canonical() Event {
	if e.Time == 0 {
		e.Time = time.Now().Unix()
	}
	if e.Schema == "" {
		e.Schema = Schema
	}
	for _, f := range []*string{&e.Source, &e.Action, &e.Subject.Type, &e.Subject.Name, &e.Key, &e.From, &e.To, &e.Reason, &e.Actor, &e.URL, &e.Machine, &e.Resource, &e.ID} {
		*f = clean(*f)
	}
	if e.ID == "" {
		b, _ := json.Marshal(e)
		h := sha256.Sum256(b)
		e.ID = hex.EncodeToString(h[:16])
	}
	return e
}

func clean(s string) string {
	// Provider text never gets to write terminal escape sequences.
	s = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, s)
	return strings.Join(strings.Fields(s), " ")
}
