package feed

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"forgejo.romaine.life/ordos/netclient"
)

// MaxEvents is the most an outbox holds unsent, and the most the Switchyard keeps.
const MaxEvents = 10000

// Config is where a program's dispatches wait and where they go: Dir holds the outbox,
// published to URL's Topic with the ntfy token in TokenFile.
type Config struct {
	Dir, URL, Topic, TokenFile string
	// HTTP delivers the outbox; nil is netclient's shared client, which writes its
	// retries to stderr.
	HTTP *http.Client
	// Told tells the world that sends this outbox that a dispatch was newly queued
	// (OutboxChannel); nil tells none, and the dispatch waits for that world's next send.
	// Enqueue calls it once the dispatch is durable and the outbox's lock is let go; it
	// answers nothing, since the write is the acknowledgement.
	Told func()
}

type pendingEvents struct {
	Queue []Event          `json:"queue"`
	Seen  map[string]int64 `json:"seen"`
}

func readOutbox(c Config) (pendingEvents, error) {
	s := pendingEvents{Seen: map[string]int64{}}
	b, err := os.ReadFile(filepath.Join(c.Dir, "outbox.json"))
	if errors.Is(err, os.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return s, err
	}
	if err = json.Unmarshal(b, &s); err != nil {
		return s, fmt.Errorf("activity outbox: %w", err)
	}
	if s.Seen == nil {
		s.Seen = map[string]int64{}
	}
	return s, nil
}
func saveOutbox(c Config, s pendingEvents) error {
	b, err := json.Marshal(s)
	if err != nil {
		return err
	}
	return writeAtomic(filepath.Join(c.Dir, "outbox.json"), b)
}

// Enqueue acknowledges only a durable local write. Producers can then commit
// their own cursor without confusing a network outage with a lost event. Once a
// dispatch is newly queued, c.Told says so, after the lock is let go, so the view
// that sends it hears at once.
func Enqueue(c Config, events []Event) error {
	queued, err := enqueue(c, events)
	if queued && c.Told != nil {
		c.Told()
	}
	return err
}

func enqueue(c Config, events []Event) (queued bool, err error) {
	unlock, err := lockOutbox(c.Dir)
	if err != nil {
		return false, err
	}
	defer unlock()
	s, err := readOutbox(c)
	if err != nil {
		return false, err
	}
	cutoff := time.Now().Add(-KeepDays * 24 * time.Hour).Unix()
	for id, at := range s.Seen {
		if at < cutoff {
			delete(s.Seen, id)
		}
	}
	for _, e := range events {
		e = e.Canonical()
		if _, ok := s.Seen[e.ID]; ok {
			continue
		}
		if len(s.Queue) >= MaxEvents {
			return false, fmt.Errorf("activity outbox has %d pending events; delivery needs attention", MaxEvents)
		}
		s.Queue = append(s.Queue, e)
		s.Seen[e.ID] = e.Time
		queued = true
	}
	if err := saveOutbox(c, s); err != nil {
		return false, err
	}
	return queued, nil
}

// sendLimit is the most one Flush sends, so a backlog can't hold up its caller.
const sendLimit = 20

// Flush removes an event only after ntfy acknowledges it. Stable event IDs
// deduplicate a request whose response was lost after the server accepted it.
// When events stay queued, the error says how many and how old the oldest is.
func Flush(ctx context.Context, c Config) (err error) {
	unlock, err := lockOutbox(c.Dir)
	if err != nil {
		return err
	}
	defer unlock()
	s, err := readOutbox(c)
	if err != nil {
		return err
	}
	if len(s.Queue) == 0 {
		return nil
	}
	defer func() {
		if err == nil && len(s.Queue) > 0 {
			err = fmt.Errorf("sent %d this run, the most one run sends", sendLimit)
		}
		if err != nil && len(s.Queue) > 0 {
			err = fmt.Errorf("%s: %w", waiting(s.Queue, time.Now()), err)
		}
	}()
	token, err := os.ReadFile(c.TokenFile)
	if err != nil {
		return fmt.Errorf("activity sign-in: %w", err)
	}
	if strings.TrimSpace(string(token)) == "" {
		return fmt.Errorf("activity sign-in is missing")
	}
	for i := 0; i < sendLimit && len(s.Queue) > 0; i++ {
		message, err := json.Marshal(s.Queue[0])
		if err != nil {
			return err
		}
		body, _ := json.Marshal(map[string]any{"topic": c.Topic, "message": string(message), "title": "ecosystem activity", "priority": 1})
		req, err := http.NewRequestWithContext(ctx, "POST", strings.TrimRight(c.URL, "/")+"/", bytes.NewReader(body))
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(token)))
		req.Header.Set("Content-Type", "application/json")
		client := c.HTTP
		if client == nil {
			client = netclient.Client()
		}
		// A repeat after a lost answer is dropped by its event ID, so it is safe to resend.
		resp, err := client.Do(netclient.Idempotent(req))
		if err != nil {
			return err
		}
		_, readErr := io.Copy(io.Discard, io.LimitReader(resp.Body, 1024*1024))
		resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return fmt.Errorf("ntfy answered %s", resp.Status)
		}
		if readErr != nil {
			return readErr
		}
		s.Queue = s.Queue[1:]
		if err = saveOutbox(c, s); err != nil {
			return err
		}
	}
	return nil
}

// waiting describes a queue left behind: its size and its oldest event's age.
func waiting(queue []Event, now time.Time) string {
	oldest := queue[0].Time
	for _, e := range queue {
		oldest = min(oldest, e.Time)
	}
	noun := "dispatches"
	if len(queue) == 1 {
		noun = "dispatch"
	}
	return fmt.Sprintf("%d %s, the oldest from %s ago", len(queue), noun, elapsed(now.Sub(time.Unix(oldest, 0))))
}

func elapsed(d time.Duration) string {
	switch {
	case d < time.Minute:
		return "under a minute"
	case d < 2*time.Minute:
		return "1 minute"
	case d < time.Hour:
		return fmt.Sprintf("%d minutes", int(d.Minutes()))
	case d < 48*time.Hour:
		return fmt.Sprintf("%.1f hours", d.Hours())
	default:
		return fmt.Sprintf("%d days", int(d.Hours()/24))
	}
}

// Publish keeps the events in the outbox, then sends what waits there; an event is
// delivered later by a Flush when ntfy can't take it now.
func Publish(ctx context.Context, c Config, events []Event) error {
	err := Enqueue(c, events)
	return errors.Join(err, Flush(ctx, c))
}

func writeAtomic(path string, b []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".activity-*")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
	if _, err = f.Write(b); err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	return os.Rename(name, path)
}
