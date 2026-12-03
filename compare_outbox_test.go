package feed

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"forgejo.romaine.life/romaine-life/netclient"
)

// The outbox and the stream side by side with the Rust crate (rust/src/compare.rs). Both
// sides talk to a raw TCP server that answers each request with bytes the case scripts,
// so the Rust run gets exactly the answers the Go run got; each side records what it
// sent, what it said and what its outbox holds after each step. README.md, Testing.

// rawReply is one scripted answer: its bytes (hex), then "close" the connection, "hang"
// until the client closes it, or "keep" it for the next request.
type rawReply struct {
	Raw   string `json:"raw"`
	After string `json:"after"`
}

type rawServer struct {
	ln       net.Listener
	mu       sync.Mutex
	replies  []rawReply
	requests []string
	done     chan struct{}
	wg       sync.WaitGroup
}

const acceptedReply = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 17\r\nConnection: close\r\n\r\n{\"id\":\"accepted\"}"

func startRaw(t *testing.T, replies []rawReply) *rawServer {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &rawServer{ln: ln, replies: slices.Clone(replies), done: make(chan struct{})}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			s.wg.Add(1)
			go func() { defer s.wg.Done(); s.serve(c) }()
		}
	}()
	return s
}

func (s *rawServer) addr() string { return s.ln.Addr().String() }

func (s *rawServer) close() {
	close(s.done)
	s.ln.Close()
	s.wg.Wait()
}

func (s *rawServer) take() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.requests
	s.requests = nil
	return r
}

func (s *rawServer) serve(c net.Conn) {
	defer c.Close()
	go func() { <-s.done; c.Close() }()
	br := bufio.NewReader(c)
	for {
		req, ok := readRawRequest(br)
		if !ok {
			return
		}
		s.mu.Lock()
		s.requests = append(s.requests, hex.EncodeToString([]byte(strings.ReplaceAll(req, s.addr(), "<server>"))))
		reply := rawReply{Raw: hex.EncodeToString([]byte(acceptedReply)), After: "close"}
		if len(s.replies) > 0 {
			reply, s.replies = s.replies[0], s.replies[1:]
		}
		s.mu.Unlock()
		b, _ := hex.DecodeString(reply.Raw)
		c.Write(b)
		switch reply.After {
		case "keep":
			continue
		case "hang":
			io.Copy(io.Discard, br)
		}
		return
	}
}

// readRawRequest reads one request and gives it normalized: its request line, its headers
// with lower-case names sorted, and its body.
func readRawRequest(br *bufio.Reader) (string, bool) {
	line, err := br.ReadString('\n')
	if err != nil {
		return "", false
	}
	var headers []string
	length, chunked := 0, false
	for {
		h, err := br.ReadString('\n')
		if err != nil {
			return "", false
		}
		h = strings.TrimRight(h, "\r\n")
		if h == "" {
			break
		}
		name, value, _ := strings.Cut(h, ":")
		name, value = strings.ToLower(name), strings.TrimSpace(value)
		headers = append(headers, name+": "+value)
		switch name {
		case "content-length":
			length, _ = strconv.Atoi(value)
		case "transfer-encoding":
			chunked = strings.Contains(value, "chunked")
		}
	}
	var body []byte
	if chunked {
		for {
			size, err := br.ReadString('\n')
			if err != nil {
				return "", false
			}
			n, _ := strconv.ParseInt(strings.TrimSpace(size), 16, 64)
			chunk := make([]byte, n+2)
			if _, err := io.ReadFull(br, chunk); err != nil {
				return "", false
			}
			if n == 0 {
				break
			}
			body = append(body, chunk[:n]...)
		}
	} else if length > 0 {
		body = make([]byte, length)
		if _, err := io.ReadFull(br, body); err != nil {
			return "", false
		}
	}
	slices.Sort(headers)
	return strings.TrimRight(line, "\r\n") + "\n" + strings.Join(headers, "\n") + "\n\n" + string(body), true
}

var tempName = regexp.MustCompile(`\.activity-[0-9]+`)

// normalize puts placeholders for what differs between runs: the case's folder, the
// server's address, a temporary file's random number.
func normalize(s, dir, addr string) string {
	if dir != "" {
		s = strings.ReplaceAll(s, dir, "<dir>")
	}
	if addr != "" {
		s = strings.ReplaceAll(s, addr, "<server>")
	}
	return tempName.ReplaceAllString(s, ".activity-N")
}

// recorded is a file's bytes in hex, a digest of them when large, or "-" when absent.
func recorded(path string) string {
	b, err := os.ReadFile(path)
	if err != nil {
		return "-"
	}
	if len(b) > 64*1024 {
		h := sha256.Sum256(b)
		return "sha256:" + hex.EncodeToString(h[:])
	}
	return hex.EncodeToString(b)
}

type fileSetup struct {
	Kind string `json:"kind"` // file or dir
	Text string `json:"text,omitempty"`
}

type outboxOp struct {
	Op     string  `json:"op"` // enqueue, flush, flush_canceled, publish
	Events []Event `json:"events,omitempty"`
}

type outboxResult struct {
	Err      string   `json:"err"`
	Outbox   string   `json:"outbox"`
	Requests []string `json:"requests"`
	Log      []string `json:"log"`
}

type outboxCase struct {
	Name    string         `json:"name"`
	Base    int64          `json:"base"`
	Outbox  *fileSetup     `json:"outbox,omitempty"`
	Token   *fileSetup     `json:"token,omitempty"`
	LockDir bool           `json:"lock_dir,omitempty"`
	NoDir   bool           `json:"no_dir,omitempty"`
	URL     string         `json:"url"`
	Client  string         `json:"client"`
	Replies []rawReply     `json:"replies"`
	Ops     []outboxOp     `json:"ops"`
	Results []outboxResult `json:"results"`
}

func setUp(path string, f *fileSetup) error {
	if f == nil || f.Kind == "none" {
		return nil
	}
	if f.Kind == "dir" {
		return os.Mkdir(path, 0o755)
	}
	b, _ := hex.DecodeString(f.Text)
	return os.WriteFile(path, b, 0o600)
}

func runOutboxCase(t *testing.T, oc *outboxCase) {
	root := t.TempDir()
	dir := filepath.Join(root, "outbox")
	if !oc.NoDir {
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := setUp(filepath.Join(dir, "outbox.json"), oc.Outbox); err != nil {
			t.Fatal(err)
		}
		if oc.LockDir {
			os.Mkdir(filepath.Join(dir, "outbox.lock"), 0o755)
		}
	}
	token := filepath.Join(root, "token")
	if err := setUp(token, oc.Token); err != nil {
		t.Fatal(err)
	}
	server := startRaw(t, oc.Replies)
	defer server.close()
	var logMu sync.Mutex
	var logs []string
	log := func(line string) {
		logMu.Lock()
		defer logMu.Unlock()
		if i := strings.LastIndex(line, " in "); i >= 0 {
			line = line[:i]
		}
		logs = append(logs, normalize(line, root, server.addr()))
	}
	opts := netclient.Options{NoRetry: true}
	if oc.Client == "retry" {
		opts = netclient.Options{FirstPause: 10 * time.Millisecond, MaxPause: 10 * time.Millisecond, GiveUp: 5 * time.Second, Log: log}
	}
	c := Config{Dir: dir, Topic: "activity", TokenFile: token, HTTP: netclient.New(opts)}
	switch oc.URL {
	case "server":
		c.URL = "http://" + server.addr()
	case "server//":
		c.URL = "http://" + server.addr() + "//"
	case "unreachable":
		c.URL = "http://127.0.0.1:1"
	case "bad":
		c.URL = "://x"
	}
	for _, op := range oc.Ops {
		var err error
		ctx := context.Background()
		switch op.Op {
		case "enqueue":
			err = Enqueue(c, op.Events)
		case "flush":
			err = Flush(ctx, c)
		case "flush_canceled":
			canceled, cancel := context.WithCancel(ctx)
			cancel()
			err = Flush(canceled, c)
		case "publish":
			err = Publish(ctx, c, op.Events)
		}
		r := outboxResult{Outbox: recorded(filepath.Join(dir, "outbox.json")), Requests: server.take()}
		if err != nil {
			r.Err = normalize(err.Error(), root, server.addr())
		}
		logMu.Lock()
		r.Log, logs = logs, nil
		logMu.Unlock()
		oc.Results = append(oc.Results, r)
	}
}

// Raw answers the cases choose from.
func httpReply(status, headers, body string) rawReply {
	return rawReply{Raw: hex.EncodeToString(fmt.Appendf(nil, "HTTP/1.1 %s\r\n%sContent-Length: %d\r\nConnection: close\r\n\r\n%s", status, headers, len(body), body)), After: "close"}
}

func outboxReplies() []rawReply {
	big := strings.Repeat("x", 1024*1024+100)
	return []rawReply{
		httpReply("200 OK", "", ""),
		httpReply("200 OK", "Content-Type: application/json\r\n", `{"id":"accepted"}`),
		httpReply("202 Accepted", "", "queued"),
		httpReply("204 No Content", "", ""),
		httpReply("299 Odd", "", ""),
		httpReply("503 Service Unavailable", "", "offline\n"),
		httpReply("500 Internal Server Error", "", "boom"),
		httpReply("401 Unauthorized", "", `{"code":40101}`),
		httpReply("404 Not Found", "Content-Type: text/html\r\n", "<html>no</html>"),
		httpReply("429 Too Many Requests", "", ""),
		httpReply("199 Early", "", ""),
		httpReply("300 Multiple Choices", "", ""),
		httpReply("200 OK", "", big),
		{Raw: hex.EncodeToString([]byte("HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\nshort")), After: "close"},
		{Raw: hex.EncodeToString([]byte("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n5\r\nhello\r\n0\r\n\r\n")), After: "close"},
		{Raw: hex.EncodeToString([]byte("HTTP/1.1 503 Service Unavailable\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n5\r\nhel")), After: "close"},
		{Raw: hex.EncodeToString([]byte("HTTP/1.1 302 Found\r\nLocation: /again\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")), After: "close"},
		{Raw: hex.EncodeToString([]byte("HTTP/1.1 307 Temporary Redirect\r\nLocation: /again\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")), After: "close"},
		{Raw: hex.EncodeToString([]byte("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")), After: "keep"},
		{Raw: "", After: "close"},
		{Raw: hex.EncodeToString([]byte("garbage\r\n\r\n")), After: "close"},
	}
}

var outboxTexts = []string{
	"", "null", "{}", " ", `{"queue":null,"seen":null}`, `{"queue":[],"seen":{}}`, `{"queue":"x"}`,
	`{"seen":{"a":"b"}}`, "garbage", `{"queue":[`, "\xef\xbb\xbf{}", `{"Queue":[{"id":"Q","time":1764000000,"source":"s","action":"opened","subject":{"type":"ticket","name":"n"}}],"SEEN":{"Q":1764000000}}`,
	`{"queue":[{"id":"a"}],"queue":[{"id":"b","time":1764000000}]}`, `{"queue":[{"id":"x","time":"soon"}],"seen":{}}`, `{"queue":[{"id":"\xff\xfe","time":1764000000}]}`,
	`{"seen":{"old":1,"new":99999999999}}`, `[]`, `{"queue":[{"id":"a","closed":true,"revision":2.5}]}`, `{"queue":[null,{"id":"n"}]}`,
}

var outboxWords = []string{"", "shows", "nelsonpc", "romaine-life/shows", "v0.1.2", "ATT-90", " padded  text ", "tab\there", "line\nbreak", "\x1b[31mred\x1b[0m", "é日本", "<b>&amp;</b>", " sep"}

func randomEvent(r *rand.Rand, base int64, id string) Event {
	w := func() string { return outboxWords[r.IntN(len(outboxWords))] }
	actions := []string{"opened", "merged", "published", "failed", "deployed", ""}
	types := []string{"pull-request", "release", "ticket", "machine", "pr"}
	e := Event{ID: id, Time: minutesAgo(base, r.Int64N(5*1440)), Source: w(), Action: actions[r.IntN(len(actions))],
		Subject: Subject{Type: types[r.IntN(len(types))], Name: w()}, Key: w(), Machine: w(), URL: w(), Revision: r.IntN(3)}
	if r.IntN(3) == 0 {
		e.Schema = Schema
	}
	if r.IntN(4) == 0 {
		b := r.IntN(2) == 0
		e.Closed = &b
	}
	return e
}

// minutesAgo is a time whole minutes and 30 seconds before base, far from where the
// waiting message's wording or the seen list's cutoff changes.
func minutesAgo(base int64, minutes int64) int64 { return base - minutes*60 - 30 }

// generateOutboxCases makes the cases with every time in them whole minutes and 30
// seconds before now, far from where the waiting message's wording changes. The same
// seed makes the same cases at any now.
func generateOutboxCases(r *rand.Rand, now int64) []*outboxCase {
	replies := outboxReplies()
	var cases []*outboxCase
	ev := func(id string, t int64) Event {
		return Event{Schema: Schema, ID: id, Time: t, Source: "forgejo", Action: "opened", Subject: Subject{"pull-request", "A real event"}, Key: "repo #1"}
	}
	add := func(oc *outboxCase) {
		if oc.URL == "" {
			oc.URL = "server"
		}
		if oc.Client == "" {
			oc.Client = "noretry"
		}
		if oc.Token == nil {
			oc.Token = &fileSetup{Kind: "file", Text: hex.EncodeToString([]byte("test-token"))}
		}
		cases = append(cases, oc)
	}
	// The Go tests' situations, and the edges around them.
	add(&outboxCase{Name: "retries without losing or inventing", Replies: []rawReply{replies[5]}, Ops: []outboxOp{{Op: "enqueue", Events: []Event{ev("stable", now)}}, {Op: "flush"}, {Op: "enqueue", Events: []Event{ev("stable", now)}}, {Op: "flush"}}})
	add(&outboxCase{Name: "names what waits", Replies: []rawReply{replies[5]}, Ops: []outboxOp{{Op: "enqueue", Events: []Event{ev("e0", minutesAgo(now, 222)), ev("e1", minutesAgo(now, 1)), ev("e2", now)}}, {Op: "flush"}}})
	backlog := make([]Event, 22)
	for i := range backlog {
		backlog[i] = ev(fmt.Sprint("e", i), minutesAgo(now, 1))
	}
	add(&outboxCase{Name: "a backlog past one run", Replies: slices.Repeat([]rawReply{replies[1]}, 22), Ops: []outboxOp{{Op: "enqueue", Events: backlog}, {Op: "flush"}, {Op: "flush"}, {Op: "flush"}}})
	full := make([]Event, MaxEvents)
	for i := range full {
		full[i] = ev(fmt.Sprint(i), minutesAgo(now, int64(i%5000)))
	}
	add(&outboxCase{Name: "saturated still drains", Ops: []outboxOp{{Op: "enqueue", Events: full}, {Op: "publish", Events: []Event{ev("next", now)}}, {Op: "enqueue", Events: []Event{ev("next", now)}}}})
	for _, ago := range []int64{0, 1, 2, 5, 59, 60, 61, 119, 120, 121, 2879, 2880, 2881, 4319, 4320, 43199, 43201} {
		add(&outboxCase{Name: fmt.Sprintf("waiting %d minutes", ago), Replies: []rawReply{replies[6]}, Ops: []outboxOp{{Op: "enqueue", Events: []Event{ev("w", minutesAgo(now, ago))}}, {Op: "flush"}}})
	}
	for _, tok := range []string{"", "   \n", "tok\r\n", "\ttok en  ", "\u0085tok　", "\xfftok"} {
		add(&outboxCase{Name: "token " + strconv.Quote(tok), Token: &fileSetup{Kind: "file", Text: hex.EncodeToString([]byte(tok))}, Ops: []outboxOp{{Op: "publish", Events: []Event{ev("t", now)}}}})
	}
	add(&outboxCase{Name: "no token file", Token: &fileSetup{Kind: "none"}, Ops: []outboxOp{{Op: "publish", Events: []Event{ev("t", now)}}}})
	add(&outboxCase{Name: "token is a folder", Token: &fileSetup{Kind: "dir"}, Ops: []outboxOp{{Op: "publish", Events: []Event{ev("t", now)}}}})
	add(&outboxCase{Name: "no folder", NoDir: true, Ops: []outboxOp{{Op: "enqueue", Events: []Event{ev("t", now)}}, {Op: "flush"}, {Op: "publish"}}})
	add(&outboxCase{Name: "lock is a folder", LockDir: true, Ops: []outboxOp{{Op: "enqueue", Events: []Event{ev("t", now)}}, {Op: "flush"}}})
	add(&outboxCase{Name: "outbox is a folder", Outbox: &fileSetup{Kind: "dir"}, Ops: []outboxOp{{Op: "enqueue", Events: []Event{ev("t", now)}}, {Op: "flush"}}})
	for _, text := range outboxTexts {
		add(&outboxCase{Name: "outbox " + strconv.Quote(text), Outbox: &fileSetup{Kind: "file", Text: hex.EncodeToString([]byte(text))}, Ops: []outboxOp{{Op: "flush"}, {Op: "enqueue", Events: []Event{ev("t", now)}}, {Op: "flush"}}})
	}
	for i, reply := range replies {
		add(&outboxCase{Name: fmt.Sprint("reply ", i), Replies: []rawReply{reply}, Ops: []outboxOp{{Op: "publish", Events: []Event{ev("r", minutesAgo(now, 3))}}, {Op: "flush"}}})
	}
	add(&outboxCase{Name: "unreachable", URL: "unreachable", Ops: []outboxOp{{Op: "publish", Events: []Event{ev("u", now)}}}})
	add(&outboxCase{Name: "bad URL", URL: "bad", Ops: []outboxOp{{Op: "publish", Events: []Event{ev("u", now)}}}})
	add(&outboxCase{Name: "trailing slashes", URL: "server//", Ops: []outboxOp{{Op: "publish", Events: []Event{ev("u", now)}}}})
	add(&outboxCase{Name: "canceled", Ops: []outboxOp{{Op: "enqueue", Events: []Event{ev("c", now)}}, {Op: "flush_canceled"}}})
	add(&outboxCase{Name: "retry after 503", Client: "retry", Replies: []rawReply{replies[5]}, Ops: []outboxOp{{Op: "publish", Events: []Event{ev("r", now)}}}})
	add(&outboxCase{Name: "retry after a dropped connection", Client: "retry", Replies: []rawReply{{Raw: "", After: "close"}}, Ops: []outboxOp{{Op: "publish", Events: []Event{ev("r", now)}}}})
	add(&outboxCase{Name: "no ID: its own", Ops: []outboxOp{{Op: "publish", Events: []Event{{Time: now - 90, Source: "x\ty", Action: "merged", Subject: Subject{"pull-request", "n"}}, {Time: now - 90, Source: "x y", Action: "merged", Subject: Subject{"pull-request", "n"}}}}}})
	seen := fmt.Sprintf(`{"queue":null,"seen":{"recent":%d,"month":%d,"older":%d,"edge-in":%d,"edge-out":%d}}`, now-86400, now-29*86400, now-31*86400, now-30*86400+3600, now-30*86400-3600)
	add(&outboxCase{Name: "seen kept 30 days", Outbox: &fileSetup{Kind: "file", Text: hex.EncodeToString([]byte(seen))}, Ops: []outboxOp{{Op: "enqueue", Events: []Event{ev("recent", now), ev("older", now), ev("edge-in", now), ev("edge-out", now)}}, {Op: "flush"}}})

	// Generated ones.
	for i := 0; i < 400; i++ {
		oc := &outboxCase{Name: fmt.Sprint("generated ", i)}
		switch k := r.IntN(10); {
		case k < 5:
		case k < 8:
			var p pendingEvents
			p.Seen = map[string]int64{}
			for j := 0; j < r.IntN(30); j++ {
				e := randomEvent(r, now, fmt.Sprint("p", j)).Canonical()
				p.Queue = append(p.Queue, e)
				p.Seen[e.ID] = e.Time
			}
			for j := 0; j < r.IntN(5); j++ {
				p.Seen[fmt.Sprint("s", j)] = now - int64(r.IntN(60))*86400 - 43200
			}
			b, _ := json.Marshal(p)
			oc.Outbox = &fileSetup{Kind: "file", Text: hex.EncodeToString(b)}
		default:
			oc.Outbox = &fileSetup{Kind: "file", Text: hex.EncodeToString([]byte(outboxTexts[r.IntN(len(outboxTexts))]))}
		}
		if r.IntN(10) == 0 {
			oc.URL = []string{"server//", "unreachable", "bad"}[r.IntN(3)]
		}
		if r.IntN(10) == 0 {
			oc.Client = "retry"
			oc.Replies = []rawReply{replies[5], replies[1]}
			// Retries against a refused port go on until the give-up, a count set by
			// the clock; the scripted server's answers set it here.
			if oc.URL == "unreachable" {
				oc.URL = "server"
			}
		} else {
			for j := 0; j < r.IntN(8); j++ {
				oc.Replies = append(oc.Replies, replies[r.IntN(len(replies)-1)])
			}
		}
		for j := 0; j < 1+r.IntN(4); j++ {
			op := outboxOp{Op: []string{"enqueue", "flush", "publish", "publish", "enqueue", "flush_canceled"}[r.IntN(6)]}
			if op.Op == "flush_canceled" && r.IntN(3) != 0 {
				op.Op = "flush"
			}
			if op.Op == "enqueue" || op.Op == "publish" {
				for k := 0; k < r.IntN(25); k++ {
					id := ""
					if r.IntN(3) != 0 {
						id = fmt.Sprint("g", r.IntN(40))
					}
					op.Events = append(op.Events, randomEvent(r, now, id))
				}
			}
			oc.Ops = append(oc.Ops, op)
		}
		add(oc)
	}
	return cases
}

// TestCompareOutbox writes the outbox cases and the Go's results into
// $CMP_DIR/go-outbox.json. Without CMP_DIR it does nothing.
func TestCompareOutbox(t *testing.T) {
	dir := os.Getenv("CMP_DIR")
	if dir == "" {
		t.Skip("CMP_DIR not set")
	}
	// Each case is made afresh from the second its run starts, so the Rust run, its clock
	// set to the same start, reads the same ages.
	n := len(generateOutboxCases(rand.New(rand.NewPCG(90, 2)), 0))
	var cases []*outboxCase
	for i := range n {
		base := time.Now()
		oc := generateOutboxCases(rand.New(rand.NewPCG(90, 2)), base.Unix())[i]
		oc.Base = base.UnixNano()
		runOutboxCase(t, oc)
		cases = append(cases, oc)
	}
	b, _ := json.Marshal(cases)
	if err := os.WriteFile(filepath.Join(dir, "go-outbox.json"), b, 0o644); err != nil {
		t.Fatal(err)
	}
	t.Logf("%d outbox cases", len(cases))
}

type streamCase struct {
	Name     string   `json:"name"`
	URL      string   `json:"url"` // server, unreachable, bad
	Path     string   `json:"path"`
	Token    string   `json:"token"`
	SilentMS int      `json:"silent_ms"`
	CancelAt int      `json:"cancel_at"` // cancels the parent on this line heard; 0 never
	Reply    rawReply `json:"reply"`
	Heard    []string `json:"heard"`
	Err      string   `json:"err"`
	Requests []string `json:"requests"`
}

func runStreamCase(t *testing.T, sc *streamCase) {
	server := startRaw(t, []rawReply{sc.Reply})
	defer server.close()
	url := "http://" + server.addr() + sc.Path
	switch sc.URL {
	case "unreachable":
		url = "http://127.0.0.1:1" + sc.Path
	case "bad":
		url = "://x" + sc.Path
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	heard := 0
	err := Stream{URL: url, Token: sc.Token, Silent: time.Duration(sc.SilentMS) * time.Millisecond,
		Opened: func() { sc.Heard = append(sc.Heard, "opened") },
		Heard: func() {
			sc.Heard = append(sc.Heard, "heard")
			if heard++; heard == sc.CancelAt {
				cancel()
			}
		},
		Unreadable: func(err error) { sc.Heard = append(sc.Heard, "unreadable "+err.Error()) },
		Message: func(m Message) {
			b, _ := json.Marshal(m)
			sc.Heard = append(sc.Heard, "message "+string(b))
		},
	}.Read(ctx)
	sc.Err = normalize(err.Error(), "", server.addr())
	sc.Requests = server.take()
}

// bs is a backslash, so a JSON escape in a line below is written from a byte and can't be
// turned into its character by an editor.
var bs = string(rune(92))

var streamLines = []string{
	`{"event":"open"}`, `{"event":"keepalive"}`, `{"id":"m1","time":5,"event":"message","message":"hello"}`,
	`{"id":"m2","time":1764000000,"event":"message","topic":"activity","message":"{\"schema\":\"at.activity/v1\",\"source\":\"forgejo\"}"}`,
	`not json`, ``, ` `, `null`, `[]`, `{"event":"message","time":"x"}`, `{"event":"message"} trailing`, `{"event":"MESSAGE","id":"upper"}`,
	`{"Event":"message","ID":"case","Message":"keys in any case"}`, "{\"event\":\"message\",\"message\":\"\xff\xfe broken\"}", `{"event":"message","message":"\ud800 lone"}`,
	`{"event":"message","time":1.5}`, `{"event":"message","time":-0}`, `{"event":"message","time":99999999999999999999}`, `{"event":"poll_request"}`,
	`{"event":"open","event":"message","id":"later wins"}`, `{"id":"é日 raw","event":"message"}`, `{"id":"` + bs + `u00e9` + bs + `u65e5","event":"message","message":"<b>&amp;</b>` + bs + `u2028` + bs + `"` + bs + `n"}`, "{\"event\":\"message\"}\x00",
}

// streamBody frames lines as an answer's body: Content-Length, chunked in random pieces,
// up to the connection's close, or gzip.
func streamBody(r *rand.Rand, status string, body []byte) []byte {
	head := "HTTP/1.1 " + status + "\r\nContent-Type: application/x-ndjson\r\n"
	switch r.IntN(4) {
	case 0:
		return append(fmt.Appendf(nil, "%sContent-Length: %d\r\n\r\n", head, len(body)), body...)
	case 1:
		out := []byte(head + "Transfer-Encoding: chunked\r\n\r\n")
		for len(body) > 0 {
			n := min(len(body), 1+r.IntN(40))
			out = fmt.Appendf(out, "%x\r\n%s\r\n", n, body[:n])
			body = body[n:]
		}
		return append(out, "0\r\n\r\n"...)
	case 2:
		var z bytes.Buffer
		w := gzip.NewWriter(&z)
		w.Write(body)
		w.Close()
		return append(fmt.Appendf(nil, "%sContent-Encoding: gzip\r\nContent-Length: %d\r\n\r\n", head, z.Len()), z.Bytes()...)
	default:
		return append([]byte(head+"\r\n"), body...)
	}
}

func generateStreamCases(r *rand.Rand) []*streamCase {
	var cases []*streamCase
	plain := func(status string, body string, after string) rawReply {
		return rawReply{Raw: hex.EncodeToString(fmt.Appendf(nil, "HTTP/1.1 %s\r\nTransfer-Encoding: chunked\r\n\r\n%x\r\n%s\r\n0\r\n\r\n", status, len(body), body)), After: after}
	}
	add := func(sc *streamCase) {
		if sc.URL == "" {
			sc.URL = "server"
		}
		if sc.Path == "" {
			sc.Path = "/activity/json"
		}
		if sc.SilentMS == 0 {
			sc.SilentMS = 30000
		}
		cases = append(cases, sc)
	}
	lines := "{\"event\":\"open\"}\nnot json\n{\"event\":\"keepalive\"}\n{\"id\":\"m1\",\"time\":5,\"event\":\"message\",\"message\":\"hello\"}\n"
	add(&streamCase{Name: "the Go test's stream", Token: "secret", Reply: plain("200 OK", lines, "close")})
	add(&streamCase{Name: "refused", Token: "wrong", Reply: httpReply("401 Unauthorized", "", "no\n")})
	for _, status := range []string{"201 Created", "204 No Content", "500 Internal Server Error", "429 Too Many Requests", "200 Fine", "299 Odd"} {
		add(&streamCase{Name: "status " + status, Reply: httpReply(status, "", "")})
	}
	add(&streamCase{Name: "silent", SilentMS: 300, Reply: rawReply{Raw: hex.EncodeToString([]byte("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n11\r\n{\"event\":\"open\"}\n\r\n")), After: "hang"}})
	add(&streamCase{Name: "silent before any line", SilentMS: 300, Reply: rawReply{Raw: hex.EncodeToString([]byte("HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\n\r\n")), After: "hang"}})
	add(&streamCase{Name: "silent mid-line", SilentMS: 300, Reply: rawReply{Raw: hex.EncodeToString([]byte("HTTP/1.1 200 OK\r\n\r\n{\"event\":\"open\"}\n{\"event\":\"mess")), After: "hang"}})
	add(&streamCase{Name: "silent before the answer", SilentMS: 300, Reply: rawReply{Raw: "", After: "hang"}})
	add(&streamCase{Name: "silent 1.5s", SilentMS: 1500, Reply: rawReply{Raw: "", After: "hang"}})
	add(&streamCase{Name: "canceled", CancelAt: 2, Reply: rawReply{Raw: hex.EncodeToString([]byte("HTTP/1.1 200 OK\r\n\r\n{\"event\":\"open\"}\n{\"event\":\"keepalive\"}\n")), After: "hang"}})
	add(&streamCase{Name: "unreachable", URL: "unreachable"})
	add(&streamCase{Name: "bad URL", URL: "bad"})
	add(&streamCase{Name: "query", Path: "/activity/json?since=1764000000&poll=1", Reply: plain("200 OK", "{\"event\":\"open\"}\n", "close")})
	add(&streamCase{Name: "token with spaces", Token: " a b ", Reply: plain("200 OK", "", "close")})
	add(&streamCase{Name: "token outside ASCII", Token: "t" + string(rune(0xe9)), Reply: plain("200 OK", "{\"event\":\"open\"}\n", "close")})
	add(&streamCase{Name: "dropped", Reply: rawReply{Raw: "", After: "close"}})
	add(&streamCase{Name: "garbage answer", Reply: rawReply{Raw: hex.EncodeToString([]byte("garbage\r\n\r\n")), After: "close"}})
	add(&streamCase{Name: "short body", Reply: rawReply{Raw: hex.EncodeToString([]byte("HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{\"event\":\"open\"}\n{\"id\":\"part")), After: "close"}})
	add(&streamCase{Name: "broken chunk", Reply: rawReply{Raw: hex.EncodeToString([]byte("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n11\r\n{\"event\":\"open\"}\n\r\nzz\r\n")), After: "close"}})
	for _, n := range []int{512*1024 - 2, 512*1024 - 1, 512 * 1024, 512*1024 + 1} {
		long := `{"event":"message","message":"` + strings.Repeat("x", n-31) + `"}`
		for _, end := range []string{"\n", "\r\n", ""} {
			add(&streamCase{Name: fmt.Sprintf("line of %d ending %q", len(long), end), Reply: rawReply{Raw: hex.EncodeToString(streamBody(rand.New(rand.NewPCG(uint64(n), 3)), "200 OK", []byte("{\"event\":\"open\"}\n"+long+end+"{\"event\":\"keepalive\"}\n"))), After: "close"}})
		}
	}
	for i := 0; i < 500; i++ {
		var body []byte
		for j := 0; j < r.IntN(12); j++ {
			body = append(body, streamLines[r.IntN(len(streamLines))]...)
			body = append(body, []string{"\n", "\n", "\r\n", "\r", "\n\n"}[r.IntN(5)]...)
		}
		if r.IntN(4) == 0 {
			body = append(body, streamLines[r.IntN(len(streamLines))]...)
		}
		sc := &streamCase{Name: fmt.Sprint("generated ", i), Token: []string{"tok", "", "tk_AbC-9"}[r.IntN(3)]}
		status := "200 OK"
		if r.IntN(10) == 0 {
			status = []string{"401 Unauthorized", "503 Service Unavailable", "200 Fine", "301 Moved Permanently"}[r.IntN(4)]
		}
		sc.Reply = rawReply{Raw: hex.EncodeToString(streamBody(r, status, body)), After: "close"}
		if r.IntN(5) == 0 {
			sc.Reply.After = "hang"
			sc.SilentMS = 300
		}
		add(sc)
	}
	return cases
}

// TestCompareStream writes the stream cases and the Go's results into
// $CMP_DIR/go-stream.json. Without CMP_DIR it does nothing.
func TestCompareStream(t *testing.T) {
	dir := os.Getenv("CMP_DIR")
	if dir == "" {
		t.Skip("CMP_DIR not set")
	}
	cases := generateStreamCases(rand.New(rand.NewPCG(90, 3)))
	for _, sc := range cases {
		runStreamCase(t, sc)
	}
	b, _ := json.Marshal(cases)
	if err := os.WriteFile(filepath.Join(dir, "go-stream.json"), b, 0o644); err != nil {
		t.Fatal(err)
	}
	t.Logf("%d stream cases", len(cases))
}

// TestComparePeer is the Go side of one outbox shared by a Go and a Rust producer at
// once (rust/src/compare.rs starts it): it waits for the start file, then enqueues
// CMP_PEER_N dispatches one call at a time into CMP_PEER_DIR.
func TestComparePeer(t *testing.T) {
	dir := os.Getenv("CMP_PEER_DIR")
	if dir == "" {
		t.Skip("CMP_PEER_DIR not set")
	}
	n, _ := strconv.Atoi(os.Getenv("CMP_PEER_N"))
	c := Config{Dir: dir}
	os.WriteFile(filepath.Join(dir, "go-ready"), nil, 0o644)
	for {
		if _, err := os.Stat(filepath.Join(dir, "start")); err == nil {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	for i := 0; i < n; i++ {
		e := Event{Schema: Schema, ID: fmt.Sprint("go-", i), Time: time.Now().Unix(), Source: "go", Action: "added", Subject: Subject{"file", "peer"}}
		if err := Enqueue(c, []Event{e}); err != nil {
			t.Fatal(err)
		}
	}
}
