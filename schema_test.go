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

// at-update reports the world's move (ATT-55): the world moved onto a new build, its
// environment pushed, and each role the move restarted.
func TestWorldEventsAreValid(t *testing.T) {
	for _, c := range []struct{ action, typ, name, want string }{
		{"moved", "world", "at", "world at"},
		{"updated", "world", "at", "world at"},
		{"restarted", "role", "tuner", "role tuner"},
	} {
		e := Event{Schema: Schema, Source: "at-update", Action: c.action, Subject: Subject{Type: c.typ, Name: c.name}}
		if err := e.Valid(); err != nil {
			t.Fatalf("%s %s: %v", c.action, c.typ, err)
		}
		if got := e.subject(); got != c.want {
			t.Fatalf("subject %q, want %q", got, c.want)
		}
	}
}
