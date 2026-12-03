package feed

import (
	"encoding/json"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
)

// TestCompare writes the Go package's answers over generated dispatches into
// $CMP_DIR/go-events.json, for the Rust crate to be checked against (rust/src/compare.rs):
// each event's canonical form, its validity, its sentence and its badge; IsRelease over
// messages; and the vocabulary. Without CMP_DIR it does nothing. README.md, Testing.
func TestCompare(t *testing.T) {
	dir := os.Getenv("CMP_DIR")
	if dir == "" {
		t.Skip("CMP_DIR not set")
	}
	type c struct {
		Op  string `json:"op"`
		In  string `json:"in"`
		Arg string `json:"arg,omitempty"`
		Out string `json:"out"`
	}
	r := rand.New(rand.NewPCG(90, 52))
	actions := append(slices.Sorted(func(yield func(string) bool) {
		for k := range Actions {
			if !yield(k) {
				return
			}
		}
	}), "", "deployed", "Merged", "straße", "ǆ-ᾳ", "x y")
	subjects := append(slices.Sorted(func(yield func(string) bool) {
		for k := range Subjects {
			if !yield(k) {
				return
			}
		}
	}), "", "pr", "Ticket")
	words := []string{"", "", "shows", "nelsonpc", "romaine-life/shows", "v0.1.2", "ATT-90", " padded  text ", "tab\there",
		"line\nbreak", "\x1b[31mred\x1b[0m", "nbsp x", "ideographic　space", "nel\u0085x", "<b>&amp;</b>", "é日本", "\x7f", "a  b\r\nc"}
	text := func() string {
		s := words[r.IntN(len(words))]
		if r.IntN(4) == 0 {
			s += words[r.IntN(len(words))]
		}
		return s
	}
	var cases []c
	add := func(op, in, arg, out string) { cases = append(cases, c{op, in, arg, out}) }
	for i := 0; i < 5000; i++ {
		e := Event{
			Schema: []string{"", Schema, "at.activity/v2", " at.activity/v1"}[r.IntN(4)],
			Time:   1764000000 + r.Int64N(1e6),
			Source: text(), Action: actions[r.IntN(len(actions))],
			Subject: Subject{Type: subjects[r.IntN(len(subjects))], Name: text()},
			Key:     text(), From: text(), To: text(), Reason: text(), Actor: text(), URL: text(),
			Resource: text(), Revision: []int{0, 0, 3, -1}[r.IntN(4)],
		}
		if r.IntN(3) == 0 {
			e.Machine = []string{"nelsonpc", "treadmill", ""}[r.IntN(3)]
			if r.IntN(2) == 0 {
				e.Subject = Subject{Type: "machine", Name: e.Machine}
			}
		}
		if r.IntN(3) == 0 {
			b := r.IntN(2) == 0
			e.Closed = &b
		}
		if r.IntN(4) == 0 {
			e.ID = text()
		}
		in, _ := json.Marshal(e)
		ce := e.Canonical()
		out, _ := json.Marshal(ce)
		add("canonical", string(in), "", string(out))
		valid := "ok"
		if err := ce.Valid(); err != nil {
			valid = err.Error()
		}
		add("valid", string(out), "", valid)
		if ce.Valid() == nil {
			add("sentence", string(out), "", ce.Sentence())
		}
		add("badge", "", e.Action, Badge(e.Action))
		repo := []string{"shows", "show", "romaine-life/shows", ""}[r.IntN(4)]
		msg := string(out)
		switch r.IntN(4) {
		case 0:
			msg = `{"source":"forgejo","action":"` + []string{"updated", "removed", "published"}[r.IntN(3)] + `","subject":{"type":"release","name":"shows v0.` + strconv.Itoa(r.IntN(9)) + `"}}`
		case 1:
			msg = `{"source":"forgejo","time":"x","subject":{"type":"release","name":"shows v1"}}`
		case 2:
			msg = msg[:r.IntN(len(msg))]
		}
		add("is_release", msg, repo, strconv.FormatBool(IsRelease(msg, repo)))
	}
	add("vocabulary", "", "", Vocabulary())
	b, _ := json.Marshal(cases)
	if err := os.WriteFile(filepath.Join(dir, "go-events.json"), b, 0o644); err != nil {
		t.Fatal(err)
	}
	t.Logf("%d cases", len(cases))
}
