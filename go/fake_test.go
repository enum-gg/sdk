package enum

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// fake is an API made of one HTTP server.
type fake struct {
	t      *testing.T
	client *Client
	// rest answers what is not the stream, and a stream that is refused.
	rest func(w http.ResponseWriter, r *http.Request)
	// subscribed is called for each subscribe message, with the number of its
	// connection from 1.
	subscribed func(c *fakeConn, m subscribeMessage)

	mu     sync.Mutex
	refuse int // HTTP status for the stream
	opened int
	asked  []subscribeMessage
	reads  []string
}

type fakeConn struct {
	*websocket.Conn
	number int
	said   int // subscribe messages on it
}

type subscribeMessage struct {
	Servers []string
	Events  []string
	After   string
}

func newFake(t *testing.T) *fake {
	t.Helper()
	f := &fake{t: t}
	f.subscribed = func(c *fakeConn, m subscribeMessage) { c.send(subscribedTo(m.After)) }
	server := httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(server.Close)
	var err error
	f.client, err = NewClient(Options{Key: "enum_test", BaseURL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func (f *fake) serve(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") != "Bearer enum_test" || !strings.HasPrefix(r.Header.Get("User-Agent"), "enum-sdk-go/") {
		f.t.Errorf("%s came without the key or the name of the SDK", r.URL)
	}
	f.mu.Lock()
	stream := r.URL.Path == "/v1/stream"
	if stream {
		f.opened++
	} else {
		f.reads = append(f.reads, r.Method+" "+r.URL.RequestURI())
	}
	number, refuse := f.opened, f.refuse
	f.mu.Unlock()
	if !stream || refuse != 0 {
		f.rest(w, r)
		return
	}
	ws, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer func() { _ = ws.CloseNow() }()
	c := &fakeConn{Conn: ws, number: number}
	for {
		_, raw, err := ws.Read(context.Background())
		if err != nil {
			return
		}
		var m subscribeMessage
		if err := json.Unmarshal(raw, &m); err != nil {
			f.t.Error(err)
		}
		c.said++
		f.mu.Lock()
		if c.said == 1 {
			f.asked = append(f.asked, m)
		}
		f.mu.Unlock()
		f.subscribed(c, m)
	}
}

func (f *fake) set(change func()) { f.mu.Lock(); defer f.mu.Unlock(); change() }

func (f *fake) readsSoFar() []string { f.mu.Lock(); defer f.mu.Unlock(); return slices.Clone(f.reads) }

func (f *fake) askedSoFar() []subscribeMessage {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.asked)
}

func (f *fake) connections() int { f.mu.Lock(); defer f.mu.Unlock(); return f.opened }

func (c *fakeConn) send(messages ...string) {
	for _, m := range messages {
		_ = c.Write(context.Background(), websocket.MessageText, []byte(m))
	}
}

func answer(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(body))
}

func eventID(n int) string { return fmt.Sprintf("evt_%013d", n) }

func subscribedTo(after string) string {
	if after == "" {
		after = eventID(0)
	}
	return `{"type":"subscribed","cursor":"` + after + `"}`
}

// at is second n of the day the tests play on.
func at(n int) time.Time { return time.Date(2026, 1, 1, 0, 0, n, 0, time.UTC) }

func toJSON(v any) string {
	raw, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return string(raw)
}

func eventOf(n, second int, server, typ, data string) string {
	when := toJSON(at(second))
	return fmt.Sprintf(`{"type":"event","event":{"id":%q,"type":%q,"occurredAt":%s,"recordedAt":%s,"projectId":"p","server":{"id":%q,"label":null,"name":"S"},"data":%s}}`,
		eventID(n), typ, when, when, server, data)
}

func mapEvent(n int) string {
	return eventOf(n, n, "s", "server.map_changed", fmt.Sprintf(`{"previous":null,"current":"m%d"}`, n))
}

// quick is a stream that does not take its time.
func (f *fake) quick(opts StreamOptions) *Stream {
	if opts.OnError == nil {
		opts.OnError = func(err error) { f.t.Logf("reported: %v", err) }
	}
	s := f.client.Stream(opts)
	s.pace.firstWait, s.pace.mostWait = 10*time.Millisecond, 20*time.Millisecond
	s.pace.tryLater, s.pace.early = 10*time.Millisecond, 5*time.Millisecond
	return s
}

// follow reads a stream beside the test until the test is over, which must
// leave nothing behind.
func follow(t *testing.T, s *Stream, handle func(Event)) (stop func() error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		var last error
		for event, err := range s.Events(ctx) {
			if last = err; err == nil && handle != nil {
				handle(event)
			}
		}
		done <- last
	}()
	stop = sync.OnceValue(func() error {
		cancel()
		select {
		case err := <-done:
			return err
		case <-time.After(10 * time.Second):
			return errors.New("the loop did not end")
		}
	})
	t.Cleanup(func() { _ = stop() })
	return stop
}

func until(t *testing.T, what string, check func() bool) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(2 * time.Millisecond) {
		if check() {
			return
		}
	}
	t.Fatalf("never happened: %s", what)
}

// nothingLeft fails when a goroutine of a stream or its WebSocket still runs.
func nothingLeft(t *testing.T) {
	t.Helper()
	var left string
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if left = running(); left == "" {
			return
		}
	}
	t.Fatalf("still running:\n%s", left)
}

func running() string {
	var ours []string
	buf := make([]byte, 1<<20)
	for g := range strings.SplitSeq(string(buf[:runtime.Stack(buf, true)]), "\n\n") {
		if strings.Contains(g, "sdk/go.(*fake)") {
			continue // the other side
		}
		if strings.Contains(g, "sdk/go.(*Stream)") || strings.Contains(g, "sdk/go.(*tracker)") || strings.Contains(g, "coder/websocket") {
			ours = append(ours, g)
		}
	}
	return strings.Join(ours, "\n\n")
}

// log collects from the loop for the test.
type log[T any] struct {
	mu  sync.Mutex
	all []T
}

func (l *log[T]) add(v T)  { l.mu.Lock(); defer l.mu.Unlock(); l.all = append(l.all, v) }
func (l *log[T]) get() []T { l.mu.Lock(); defer l.mu.Unlock(); return slices.Clone(l.all) }
func (l *log[T]) len() int { return len(l.get()) }

func equal(t *testing.T, what string, got, want any) {
	t.Helper()
	if g, w := toJSON(got), toJSON(want); g != w {
		t.Fatalf("%s:\n got %s\nwant %s", what, g, w)
	}
}

func isCode(err error, code string) bool {
	e, ok := errors.AsType[*Error](err)
	return ok && e.Code == code
}
