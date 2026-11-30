package feed

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"forgejo.romaine.life/romaine-life/netclient"
)

func testConfig(t *testing.T) Config {
	t.Helper()
	dir := t.TempDir()
	token := filepath.Join(dir, "token")
	if err := os.WriteFile(token, []byte("test-token"), 0600); err != nil {
		t.Fatal(err)
	}
	return Config{Dir: dir, URL: "http://127.0.0.1:1", Topic: "activity", TokenFile: token, HTTP: netclient.New(netclient.Options{NoRetry: true})}
}

func exampleEvent(id string) Event {
	return Event{Schema: Schema, ID: id, Time: time.Now().Unix(), Source: "forgejo", Action: "opened", Subject: Subject{"pull-request", "A real event"}, Key: "repo #1"}
}

func TestOutboxRetriesWithoutLosingOrInventingEvents(t *testing.T) {
	var requests atomic.Int32
	var received []Event
	var mu sync.Mutex
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-token" {
			t.Error("missing source authentication")
		}
		var p struct{ Topic, Message string }
		json.NewDecoder(r.Body).Decode(&p)
		var e Event
		json.Unmarshal([]byte(p.Message), &e)
		mu.Lock()
		received = append(received, e)
		mu.Unlock()
		if requests.Add(1) == 1 {
			http.Error(w, "offline", 503)
			return
		}
		fmt.Fprint(w, `{"id":"accepted"}`)
	}))
	defer server.Close()
	c := testConfig(t)
	c.URL = server.URL
	e := exampleEvent("stable")
	if err := Enqueue(c, []Event{e}); err != nil {
		t.Fatal(err)
	}
	if err := Flush(context.Background(), c); err == nil {
		t.Fatal("failed delivery must be reported")
	}
	s, err := readOutbox(c)
	if err != nil || len(s.Queue) != 1 {
		t.Fatal(s, err)
	}
	if err := Enqueue(c, []Event{e}); err != nil {
		t.Fatal(err)
	}
	if err := Flush(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	s, _ = readOutbox(c)
	if len(s.Queue) != 0 {
		t.Fatal("acknowledged event stayed queued")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(received) != 2 || received[0].ID != "stable" || received[1].ID != "stable" {
		t.Fatal(received)
	}
}

func TestConcurrentProducersShareOneOutbox(t *testing.T) {
	c := testConfig(t)
	var group sync.WaitGroup
	for i := 0; i < 12; i++ {
		group.Add(1)
		go func(i int) {
			defer group.Done()
			if err := Enqueue(c, []Event{exampleEvent(fmt.Sprint(i))}); err != nil {
				t.Error(err)
			}
		}(i)
	}
	group.Wait()
	s, err := readOutbox(c)
	if err != nil || len(s.Queue) != 12 {
		t.Fatal(len(s.Queue), err)
	}
}

func TestSaturatedOutboxStillDrainsWhenAProducerCannotEnqueue(t *testing.T) {
	c := testConfig(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) }))
	defer server.Close()
	c.URL = server.URL
	events := make([]Event, MaxEvents)
	for i := range events {
		events[i] = exampleEvent(fmt.Sprint(i))
	}
	if err := Enqueue(c, events); err != nil {
		t.Fatal(err)
	}
	if err := Publish(context.Background(), c, []Event{exampleEvent("next")}); err == nil {
		t.Fatal("full queue acknowledged a rejected event")
	}
	s, err := readOutbox(c)
	if err != nil || len(s.Queue) != MaxEvents-20 {
		t.Fatal("a full queue stopped draining", len(s.Queue), err)
	}
	if err := Enqueue(c, []Event{exampleEvent("next")}); err != nil {
		t.Fatal("producer could not retry after delivery freed space", err)
	}
}

// The waiting item says how much is stuck and since when (AHT-83).
func TestFlushNamesWhatIsWaiting(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Error(w, "offline", 503) }))
	defer server.Close()
	c := testConfig(t)
	c.URL = server.URL
	var events []Event
	for i, ago := range []time.Duration{3*time.Hour + 42*time.Minute, time.Minute, 0} {
		e := exampleEvent(fmt.Sprint("e", i))
		e.Time = time.Now().Add(-ago).Unix()
		events = append(events, e)
	}
	if err := Enqueue(c, events); err != nil {
		t.Fatal(err)
	}
	err := Flush(context.Background(), c)
	if err == nil || !strings.HasPrefix(err.Error(), "3 dispatches, the oldest from 3.7 hours ago: ntfy answered 503") || !strings.Contains(err.Error(), "503") {
		t.Fatalf("%v", err)
	}
}

// A backlog larger than one run sends is still reported, not left silent.
func TestFlushReportsABacklogItCouldNotFinish(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, `{"id":"accepted"}`) }))
	defer server.Close()
	c := testConfig(t)
	c.URL = server.URL
	var events []Event
	for i := 0; i < sendLimit+2; i++ {
		e := exampleEvent(fmt.Sprint("e", i))
		e.Time = time.Now().Add(-90 * time.Second).Unix()
		events = append(events, e)
	}
	if err := Enqueue(c, events); err != nil {
		t.Fatal(err)
	}
	err := Flush(context.Background(), c)
	if err == nil || err.Error() != "2 dispatches, the oldest from 1 minute ago: sent 20 this run, the most one run sends" {
		t.Fatalf("%v", err)
	}
	if err := Flush(context.Background(), c); err != nil {
		t.Fatal("a drained outbox reported", err)
	}
}

func TestWaitingAges(t *testing.T) {
	now := time.Unix(1_000_000, 0)
	for ago, want := range map[time.Duration]string{0: "1 dispatch, the oldest from under a minute ago", 5 * time.Minute: "1 dispatch, the oldest from 5 minutes ago", 72 * time.Hour: "1 dispatch, the oldest from 3 days ago"} {
		if got := waiting([]Event{{Time: now.Add(-ago).Unix()}}, now); got != want {
			t.Errorf("%v: %q", ago, got)
		}
	}
}
