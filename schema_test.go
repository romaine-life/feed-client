package feed

import "testing"

// at-update reports its app execution aliases (AU-7) as registered and removed;
// an event the schema refused failed every PC's run (SHOWS-32).
func TestAtUpdateAliasEventsAreValid(t *testing.T) {
	for _, action := range []string{"registered", "removed"} {
		e := Event{Schema: Schema, Source: "at-update", Action: action, Subject: Subject{Type: "app-aliases", Name: "shows"}}
		if err := e.Valid(); err != nil {
			t.Fatalf("%s app-aliases: %v", action, err)
		}
		if got, want := e.subject(), "app aliases shows"; got != want {
			t.Fatalf("subject %q, want %q", got, want)
		}
	}
}
