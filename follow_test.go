package feed

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestStreamHandsOnOpenAndMessagesThenSaysWhyItEnded(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer secret" {
			http.Error(w, "no", http.StatusUnauthorized)
			return
		}
		fmt.Fprintln(w, `{"event":"open"}`)
		fmt.Fprintln(w, `not json`)
		fmt.Fprintln(w, `{"event":"keepalive"}`)
		fmt.Fprintln(w, `{"id":"m1","time":5,"event":"message","message":"hello"}`)
	}))
	defer server.Close()
	var opened, heard, unreadable int
	var got []Message
	err := Stream{URL: server.URL, Token: "secret", Silent: time.Minute,
		Opened:     func() { opened++ },
		Heard:      func() { heard++ },
		Unreadable: func(error) { unreadable++ },
		Message:    func(m Message) { got = append(got, m) },
	}.Read(context.Background())
	if err == nil || err.Error() != "ntfy closed the connection" {
		t.Fatalf("ended with %v", err)
	}
	if opened != 1 || heard != 4 || unreadable != 1 || len(got) != 1 || got[0] != (Message{ID: "m1", Time: 5, Event: "message", Message: "hello"}) {
		t.Fatal(opened, heard, unreadable, got)
	}
	err = Stream{URL: server.URL, Token: "wrong", Silent: time.Minute}.Read(context.Background())
	if err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("a refused sign-in ended with %v", err)
	}
}

func TestStreamGivesUpOnSilence(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintln(w, `{"event":"open"}`)
		w.(http.Flusher).Flush()
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer server.Close()
	defer close(release)
	err := Stream{URL: server.URL, Silent: 50 * time.Millisecond}.Read(context.Background())
	if err == nil || err.Error() != "ntfy said nothing for 50ms" {
		t.Fatalf("ended with %v", err)
	}
}

func TestFollowReconnectsUntilItsContextEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var calls atomic.Int32
	var failures []error
	Follow(ctx, time.Now, 10*time.Millisecond, func(context.Context) error {
		if calls.Add(1) == 3 {
			cancel()
			return ctx.Err()
		}
		return fmt.Errorf("attempt %d", calls.Load())
	}, func(err error) { failures = append(failures, err) })
	if calls.Load() != 3 || len(failures) != 2 || failures[1].Error() != "attempt 2" {
		t.Fatal(calls.Load(), failures)
	}
}

func TestIsReleaseReadsForgejosReleaseDispatch(t *testing.T) {
	release := func(action, name string) string {
		return fmt.Sprintf(`{"schema":"at.activity/v1","source":"forgejo","action":%q,"subject":{"type":"release","name":%q}}`, action, name)
	}
	for message, want := range map[string]bool{
		release("published", "avatar-pack v1.2.0"): true,
		release("updated", "avatar-pack v1.2.0"):   true,
		release("removed", "avatar-pack v1.2.0"):   false,
		release("published", "avatar-packs v1"):    false,
		release("published", "avatars v0.1.3"):     false,
		`{"schema":"at.activity/v1","source":"homesvc/nas","action":"applied","subject":{"type":"release","name":"avatar-pack v1"}}`: false,
		`not json`: false,
	} {
		if IsRelease(message, "avatar-pack") != want {
			t.Errorf("%s: want %v", message, want)
		}
	}
}
