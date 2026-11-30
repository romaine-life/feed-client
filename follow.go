package feed

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
)

// Message is one line of ntfy's JSON stream or poll: an "open", a "keepalive", or a
// "message" with its id and publish time (Unix seconds).
type Message struct {
	ID      string `json:"id"`
	Time    int64  `json:"time"`
	Event   string `json:"event"`
	Message string `json:"message"`
}

// Stream is one subscription to an ntfy topic's JSON stream.
type Stream struct {
	// URL is the topic's stream, https://<ntfy>/<topic>/json, with any query (since=).
	URL   string
	Token string
	// Client opens it; nil is http.DefaultClient. A stream is long-lived, so the client
	// has no overall timeout: Silent ends a dead one.
	Client *http.Client
	// Silent is how long it may go without a line before it is given up: ntfy sends a
	// keepalive every 45 seconds.
	Silent time.Duration
	// Opened is called when ntfy opens the subscription, Message for each message, Heard
	// for every line, and Unreadable for a line that isn't JSON; any may be nil.
	Opened     func()
	Message    func(Message)
	Heard      func()
	Unreadable func(error)
}

// Read reads the stream until it ends, and says why it ended: it always returns an
// error, ctx's ending included.
func (s Stream) Read(parent context.Context) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.URL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+s.Token)
	silent := time.AfterFunc(s.Silent, cancel)
	defer silent.Stop()
	client := s.Client
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("answered %s", resp.Status)
	}
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 512*1024)
	for scanner.Scan() {
		silent.Reset(s.Silent)
		if s.Heard != nil {
			s.Heard()
		}
		var line Message
		if err := json.Unmarshal(scanner.Bytes(), &line); err != nil {
			if s.Unreadable != nil {
				s.Unreadable(err)
			}
			continue
		}
		switch line.Event {
		case "open":
			if s.Opened != nil {
				s.Opened()
			}
		case "message":
			if s.Message != nil {
				s.Message(line)
			}
		}
	}
	if err := scanner.Err(); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	if parent.Err() == nil && ctx.Err() != nil {
		return fmt.Errorf("ntfy said nothing for %s", s.Silent)
	}
	if parent.Err() != nil {
		return parent.Err()
	}
	return errors.New("ntfy closed the connection")
}

// Follow runs connect until ctx ends, reconnecting after each failure with a pause that
// starts at a second and doubles up to retryMost; a connection that lasted longer than
// retryMost starts the pause over. failed hears each connection's error.
func Follow(ctx context.Context, now func() time.Time, retryMost time.Duration, connect func(context.Context) error, failed func(error)) {
	pause := time.Second
	for ctx.Err() == nil {
		started := now()
		err := connect(ctx)
		if ctx.Err() != nil {
			return
		}
		failed(err)
		if now().Sub(started) > retryMost {
			pause = time.Second
		}
		select {
		case <-ctx.Done():
		case <-time.After(pause):
		}
		pause = min(pause*2, retryMost)
	}
}

// IsRelease says an activity message is Forgejo announcing a release of the repo named
// (its name alone, without the owner: nelsong6/ntfy k8s/templates/forgejo.yaml writes the
// subject "<repo name> <tag>"). Forgejo reports most release changes as "updated", so any
// release event but a deletion counts; the receiver reads which release is newest from
// Forgejo itself.
func IsRelease(message, repo string) bool {
	var e Event
	if json.Unmarshal([]byte(message), &e) != nil {
		return false
	}
	return e.Source == "forgejo" && e.Action != "removed" && e.Subject.Type == "release" && strings.HasPrefix(e.Subject.Name, repo+" ")
}
