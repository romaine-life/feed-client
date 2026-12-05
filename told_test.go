package feed

import (
	"testing"
	"time"
)

// Queueing a dispatch calls the caller's Told once it is durable; nothing newly queued
// (a dispatch already seen, or none) calls it not at all, and with no Told the write
// alone is the answer.
func TestEnqueueTellsWhatTheCallerSupplied(t *testing.T) {
	told := 0
	c := Config{Dir: t.TempDir(), Told: func() { told++ }}
	e := Event{ID: "one", Time: time.Now().Unix(), Source: "test", Action: "ran"}
	if err := Enqueue(c, []Event{e}); err != nil {
		t.Fatal(err)
	}
	if told != 1 {
		t.Fatalf("told %d times for one new dispatch", told)
	}
	if s, err := readOutbox(c); err != nil || len(s.Queue) != 1 {
		t.Fatalf("queue %v err %v when told", s.Queue, err)
	}
	if err := Enqueue(c, []Event{e}); err != nil {
		t.Fatal(err)
	}
	if err := Enqueue(c, nil); err != nil {
		t.Fatal(err)
	}
	if told != 1 {
		t.Fatalf("told %d times for nothing new", told)
	}
	c.Told = nil
	if err := Enqueue(c, []Event{{ID: "two", Time: time.Now().Unix(), Source: "test", Action: "ran"}}); err != nil {
		t.Fatal(err)
	}
}
