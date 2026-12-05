package feed

import (
	"fmt"
	"slices"
	"strings"
)

// Schema names the dispatch format. Adding an action or subject type below
// keeps v1; changing what a field means is a new version.
const Schema = "at.activity/v1"

type Subject struct {
	Type string `json:"type"`
	Name string `json:"name"`
}

type Action struct {
	Badge string
	// Phrase builds the card's sentence; {s} is the subject as written.
	Phrase string
}

// Actions is the whole action vocabulary. Producers send the key.
var Actions = map[string]Action{
	"created":    {"[+] CREATED", "Created {s}"},
	"updated":    {"[>] UPDATED", "Updated {s}"},
	"closed":     {"[x] CLOSED", "Closed {s}"},
	"reopened":   {"[<] REOPENED", "Reopened {s}"},
	"opened":     {"[+] OPENED", "Opened {s}"},
	"pushed":     {"[>] PUSHED", "Pushed new commits to {s}"},
	"edited":     {"[>] EDITED", "Edited {s}"},
	"merged":     {"[Y] MERGED", "Merged {s}"},
	"published":  {"[^] PUBLISHED", "Published {s}"},
	"installed":  {"[+] INSTALLED", "Installed {s}"},
	"upgraded":   {"[^] UPGRADED", "Upgraded {s}"},
	"removed":    {"[-] REMOVED", "Removed {s}"},
	"registered": {"[>] REGISTERED", "Registered {s}"},
	"set":        {"[>] SET", "Set {s}"},
	"started":    {"[>] STARTED", "Started {s}"},
	"stopped":    {"[-] STOPPED", "Stopped {s}"},
	"restarted":  {"[>] RESTARTED", "Restarted {s}"},
	"cloned":     {"[+] CLONED", "Cloned {s}"},
	"pulled":     {"[v] PULLED", "Pulled new commits into {s}"},
	"waiting":    {"[~] WAITING", "{s} is waiting"},
	"failed":     {"[!] FAILED", "{s} failed"},
	"recovered":  {"[o] RECOVERED", "{s} recovered"},
	"proven":     {"[o] PROVEN", "{s} proved its boot"},
	"added":      {"[+] ADDED", "Added {s}"},
	"mapped":     {"[>] MAPPED", "Mapped {s}"},
	"moved":      {"[>] MOVED", "Moved {s}"},
	"cleared":    {"[o] CLEARED", "{s} cleared its waiting work"},
	"applied":    {"[o] APPLIED", "Applied {s}"},
}

// Subjects maps each subject type to the noun written before its name.
var Subjects = map[string]string{
	"ticket":          "ticket",
	"repository":      "repository",
	"pull-request":    "pull request",
	"release":         "release",
	"tool":            "tool",
	"package":         "package",
	"scheduled-task":  "scheduled task",
	"tmux-server":     "tmux server",
	"environment":     "environment variable",
	"settings":        "settings",
	"file":            "file",
	"checkout":        "checkout",
	"claude-sessions": "Claude sessions",
	"program":         "program",
	"service":         "service",
	"credential":      "credential",
	"skill":           "skill",
	"terminal":        "terminal",
	"group":           "group",
	"drive":           "drive",
	"disk":            "disk",
	"audit-policy":    "audit policy",
	"event-log":       "event log",
	// at-update's app execution aliases, which run an app's programs off PATH (AU-7).
	"app-aliases": "app aliases",
	// The world, ordos (ATT-55): at-update pushes his world's environment and moves it
	// onto a new build, and the move restarts its roles.
	"world":    "world",
	"role":     "role",
	"machine":  "",
	"dispatch": "",
}

// Valid reports why an event cannot be read under this schema.
func (e Event) Valid() error {
	switch {
	case e.Schema != Schema:
		return fmt.Errorf("uses format %q; this viewer reads %s", e.Schema, Schema)
	case e.Source == "":
		return fmt.Errorf("names no source")
	case e.Subject.Name == "":
		return fmt.Errorf("names no subject")
	}
	if _, ok := Actions[e.Action]; !ok {
		return fmt.Errorf("has unknown action %q", e.Action)
	}
	if _, ok := Subjects[e.Subject.Type]; !ok {
		return fmt.Errorf("has unknown subject type %q", e.Subject.Type)
	}
	return nil
}

func (e Event) subject() string {
	s := strings.TrimSpace(Subjects[e.Subject.Type] + " " + e.Key)
	if e.Key != "" {
		s += ":"
	}
	return strings.TrimSpace(s + " " + e.Subject.Name)
}

// Sentence is the one-line account of what happened, built only from the
// event's fields so every source reads the same way.
func (e Event) Sentence() string {
	a := Actions[e.Action]
	s := strings.Replace(a.Phrase, "{s}", e.subject(), 1)
	if strings.HasPrefix(a.Phrase, "{s}") && Subjects[e.Subject.Type] != "" {
		s = strings.ToUpper(s[:1]) + s[1:]
	}
	switch {
	case e.From != "" && e.To != "":
		s += " from " + e.From + " to " + e.To
	case e.To != "":
		s += " to " + e.To
	}
	if e.Machine != "" && !(e.Subject.Type == "machine" && e.Subject.Name == e.Machine) {
		s += " on " + e.Machine
	}
	return s
}

func Badge(action string) string {
	if a, ok := Actions[action]; ok {
		return a.Badge
	}
	return "[?] " + strings.ToUpper(action)
}

// Vocabulary lists the actions and subject types, for docs and `activity schema`.
func Vocabulary() string {
	var b strings.Builder
	b.WriteString(Schema + "\n\nactions:\n")
	for _, k := range sortedKeys(Actions) {
		fmt.Fprintf(&b, "  %-11s %s\n", k, Actions[k].Phrase)
	}
	b.WriteString("\nsubject types:\n")
	for _, k := range sortedKeys(Subjects) {
		fmt.Fprintf(&b, "  %s\n", k)
	}
	return b.String()
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
