package enum

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func mapOf(e Event) string { return e.Data.(MapChanged).Current }

func TestResumesAcrossADropAndARestart(t *testing.T) {
	f := newFake(t)
	f.subscribed = func(c *fakeConn, m subscribeMessage) {
		c.send(subscribedTo(m.After))
		switch c.number {
		case 1:
			c.send(mapEvent(1), mapEvent(2))
			_ = c.Close(websocket.StatusGoingAway, "")
		case 2:
			// The last one again, which at least once allows.
			c.send(mapEvent(2), mapEvent(3))
		}
	}
	path := filepath.Join(t.TempDir(), "cursor.txt")
	var got log[string]
	var drops log[error]
	stop := follow(t, f.quick(StreamOptions{Cursor: FileCursor(path), OnDisconnect: drops.add}), func(e Event) {
		time.Sleep(30 * time.Millisecond) // slower than the drop: the reconnect must wait for it
		got.add(mapOf(e))
	})
	until(t, "three events", func() bool { return got.len() == 3 })
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	equal(t, "events", got.get(), []string{"m1", "m2", "m3"})
	if drops.len() != 1 || websocket.CloseStatus(drops.get()[0]) != websocket.StatusGoingAway {
		t.Fatalf("drops: %v", drops.get())
	}
	saved, err := os.ReadFile(path)
	if err != nil || string(saved) != eventID(3) {
		t.Fatalf("saved %q, %v", saved, err)
	}

	follow(t, f.quick(StreamOptions{Cursor: FileCursor(path)}), nil)
	until(t, "a third connection", func() bool { return len(f.askedSoFar()) == 3 })
	for i, want := range []string{"", eventID(2), eventID(3)} {
		equal(t, "after", f.askedSoFar()[i].After, want)
	}
}

func TestAnEventYouLeaveTheLoopOnComesAgain(t *testing.T) {
	f := newFake(t)
	f.subscribed = func(c *fakeConn, m subscribeMessage) {
		c.send(subscribedTo(m.After))
		for n := range 3 {
			if eventID(n+1) > m.After {
				c.send(mapEvent(n + 1))
			}
		}
	}
	s := f.quick(StreamOptions{})
	for _, want := range [][]string{{"m1", "m2"}, {"m2", "m3"}} {
		var got []string
		for e, err := range s.Events(t.Context()) {
			if err != nil {
				t.Fatal(err)
			}
			if got = append(got, mapOf(e)); len(got) == 2 {
				break
			}
		}
		equal(t, "events", got, want)
		nothingLeft(t)
	}
	equal(t, "cursor", s.Cursor(), eventID(2))
}

func TestNothingIsLeftBehind(t *testing.T) {
	f := newFake(t)
	f.subscribed = func(c *fakeConn, m subscribeMessage) { c.send(subscribedTo(m.After), mapEvent(1)) }
	t.Run("panic", func(t *testing.T) {
		func() {
			defer func() { _ = recover() }()
			for range f.quick(StreamOptions{}).Events(t.Context()) {
				panic("boom")
			}
		}()
		nothingLeft(t)
	})
	t.Run("cancel while handling", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		s := f.quick(StreamOptions{})
		for _, err := range s.Events(ctx) {
			if err != nil {
				t.Fatal(err)
			}
			cancel()
		}
		equal(t, "the event counts as finished", s.Cursor(), eventID(1))
		nothingLeft(t)
	})
	t.Run("an API that never answers", func(t *testing.T) {
		hang := make(chan struct{})
		defer close(hang)
		f := newFake(t)
		f.refuse = 1
		f.rest = func(http.ResponseWriter, *http.Request) { <-hang }
		for _, subscribes := range []bool{false, true} {
			if subscribes {
				f.set(func() { f.refuse = 0 })
				f.subscribed = func(*fakeConn, subscribeMessage) {}
			}
			ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
			for _, err := range f.quick(StreamOptions{}).Events(ctx) {
				t.Fatal("got something: ", err)
			}
			cancel()
			nothingLeft(t)
		}
	})
}

// The check above would be worth nothing if it could not see a running stream.
func TestARunningStreamIsSeen(t *testing.T) {
	f := newFake(t)
	connected := make(chan struct{})
	follow(t, f.quick(StreamOptions{OnConnect: func() { close(connected) }}), nil)
	<-connected
	if running() == "" {
		t.Fatal("not seen")
	}
}

func TestOneLoopAtATime(t *testing.T) {
	f := newFake(t)
	connected := make(chan struct{})
	s := f.quick(StreamOptions{OnConnect: func() { close(connected) }})
	follow(t, s, nil)
	<-connected
	for _, err := range s.Events(t.Context()) {
		if err == nil || !strings.Contains(err.Error(), "another loop") {
			t.Fatal(err)
		}
	}
}

// ends reads a stream until it gives up, and returns why.
func ends(t *testing.T, s *Stream) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for _, err := range s.Events(ctx) {
		if err != nil {
			return err
		}
	}
	return errors.New("no error")
}

func TestARefusedKeyEndsIt(t *testing.T) {
	f := newFake(t)
	f.refuse = 401
	f.rest = func(w http.ResponseWriter, _ *http.Request) {
		answer(w, 401, `{"error":"invalid_key","message":"No such key."}`)
	}
	err := ends(t, f.quick(StreamOptions{}))
	if e, ok := errors.AsType[*Error](err); !ok || e.Status != 401 || e.Code != "invalid_key" || e.Message != "No such key." {
		t.Fatal(err)
	}
	equal(t, "connections", f.connections(), 1)

	f = newFake(t)
	f.subscribed = func(c *fakeConn, m subscribeMessage) {
		c.send(subscribedTo(m.After))
		_ = c.Close(4001, "")
	}
	if err := ends(t, f.quick(StreamOptions{})); !isCode(err, "invalid_key") {
		t.Fatal("revoked: ", err)
	}
	equal(t, "connections", f.connections(), 1)
}

func TestRefusedOptions(t *testing.T) {
	const refusal = `{"type":"error","error":"unknown_server","message":"No such server: x"}`
	f := newFake(t)
	f.subscribed = func(c *fakeConn, _ subscribeMessage) { c.send(refusal) }
	if err := ends(t, f.quick(StreamOptions{Servers: []string{"x"}})); !isCode(err, "unknown_server") {
		t.Fatal(err)
	}
	equal(t, "connections", f.connections(), 1)

	// They were fine before, so it may be a server that was removed.
	f = newFake(t)
	f.subscribed = func(c *fakeConn, m subscribeMessage) {
		switch c.number {
		case 1:
			c.send(subscribedTo(m.After))
			_ = c.Close(websocket.StatusGoingAway, "")
		case 2:
			c.send(refusal)
		default:
			c.send(subscribedTo(m.After))
		}
	}
	var errs log[error]
	follow(t, f.quick(StreamOptions{Servers: []string{"x"}, OnError: errs.add}), nil)
	until(t, "a third connection", func() bool { return f.connections() == 3 })
	if errs.len() != 1 || !isCode(errs.get()[0], "unknown_server") {
		t.Fatal(errs.get())
	}

	for _, opts := range []StreamOptions{{Track: TrackServers, Events: []EventType{EventOffline}}, {Cursor: FileCursor(t.TempDir())}} {
		if err := ends(t, f.quick(opts)); err == nil || isCode(err, "") || err.Error() == "no error" {
			t.Fatalf("%+v: %v", opts, err)
		}
	}
}

func TestSaysWhyItCannotConnectAndKeepsTrying(t *testing.T) {
	f := newFake(t)
	f.refuse = 429
	f.rest = func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "1")
		answer(w, 429, `{"error":"rate_limited","message":"Your account already has 50 open connections."}`)
	}
	var errs log[error]
	connected := make(chan time.Time, 1)
	start := time.Now()
	follow(t, f.quick(StreamOptions{
		OnError:   func(err error) { errs.add(err); f.set(func() { f.refuse = 0 }) },
		OnConnect: func() { connected <- time.Now() },
	}), nil)
	if waited := (<-connected).Sub(start); waited < time.Second {
		t.Fatalf("came back after %s", waited)
	}
	if e, ok := errors.AsType[*Error](errs.get()[0]); !ok || !strings.Contains(e.Message, "50 open") || e.RetryAfter != time.Second {
		t.Fatal(errs.get())
	}
}

func TestWaitsLongerWhenTheAPIIsBusy(t *testing.T) {
	f := newFake(t)
	var when log[time.Time]
	f.subscribed = func(c *fakeConn, m subscribeMessage) {
		when.add(time.Now())
		c.send(subscribedTo(m.After))
		if c.number == 1 {
			_ = c.Close(websocket.StatusTryAgainLater, "")
		}
	}
	s := f.quick(StreamOptions{})
	s.pace.tryLater = 300 * time.Millisecond
	follow(t, s, nil)
	until(t, "a second connection", func() bool { return when.len() == 2 })
	if waited := when.get()[1].Sub(when.get()[0]); waited < 300*time.Millisecond {
		t.Fatalf("came back after %s", waited)
	}
	if usualPace.tryLater != 10*time.Second {
		t.Fatal("the contract says at least 10 seconds")
	}
}

func TestNoticesSilence(t *testing.T) {
	f := newFake(t)
	f.subscribed = func(c *fakeConn, m subscribeMessage) {
		if c.number > 1 || c.said == 1 {
			c.send(subscribedTo(m.After))
		}
	}
	var drops log[error]
	s := f.quick(StreamOptions{OnDisconnect: drops.add})
	s.pace.heartbeat, s.pace.silence = 100*time.Millisecond, 50*time.Millisecond
	follow(t, s, nil)
	until(t, "a second connection", func() bool { return f.connections() >= 2 })
	if !errors.Is(drops.get()[0], errSilent) {
		t.Fatal(drops.get())
	}
}

func TestTheHeartbeatMovesTheCursor(t *testing.T) {
	f := newFake(t)
	f.subscribed = func(c *fakeConn, m subscribeMessage) {
		if c.said > 1 && m.After != "" {
			t.Error("a heartbeat must not resume")
		}
		c.send(subscribedTo(eventID(c.said)))
	}
	s := f.quick(StreamOptions{})
	s.pace.heartbeat = 20 * time.Millisecond
	follow(t, s, nil)
	until(t, "a later cursor", func() bool { return s.Cursor() >= eventID(3) })
	equal(t, "connections", f.connections(), 1)
}

func TestUnknownThingsAreFine(t *testing.T) {
	f := newFake(t)
	f.subscribed = func(c *fakeConn, m subscribeMessage) {
		c.send(subscribedTo(m.After), `{"type":"news","x":1}`, `not json`, `{"type":"event","event":{"id":7}}`,
			eventOf(1, 1, "s", "server.exploded", `{"loud":true}`),
			eventOf(2, 2, "s", "server.offline", `{"reason":"moved","since":{"a":1}}`), mapEvent(3))
	}
	var got log[Event]
	var errs log[error]
	follow(t, f.quick(StreamOptions{OnError: errs.add}), got.add)
	until(t, "three events", func() bool { return got.len() == 3 })
	unknown, ok := got.get()[0].Data.(Unknown)
	if !ok || string(unknown.JSON) != `{"loud":true}` || got.get()[0].Type != "server.exploded" {
		t.Fatalf("%+v", got.get()[0])
	}
	equal(t, "reason", got.get()[1].Data.(Offline).Reason, "moved")
	equal(t, "reported", errs.len(), 2)
}

func TestResync(t *testing.T) {
	f := newFake(t)
	f.subscribed = func(c *fakeConn, _ subscribeMessage) {
		c.send(`{"type":"resync_required","cursor":"` + eventID(9) + `"}`)
	}
	f.rest = func(w http.ResponseWriter, _ *http.Request) {
		if len(f.readsSoFar()) == 1 {
			answer(w, 418, `{"error":"teapot","message":"Not now."}`) // a failure that no call repeats
			return
		}
		answer(w, 200, `{"servers":[{"id":"s"},{"id":"other"}],"nextCursor":null}`)
	}
	path := filepath.Join(t.TempDir(), "cursor")
	if err := os.WriteFile(path, []byte(eventID(3)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var got log[Server]
	var errs log[error]
	var s *Stream
	s = f.quick(StreamOptions{Servers: []string{"s"}, Cursor: FileCursor(path), OnError: errs.add, OnResync: func(servers []Server) {
		if s.Cursor() != eventID(3) {
			t.Error("the cursor moved before the servers were handed over")
		}
		for _, server := range servers {
			got.add(server)
		}
	}})
	follow(t, s, nil)
	until(t, "the cursor moves on", func() bool { return s.Cursor() == eventID(9) })
	if got.len() != 1 || got.get()[0].ID != "s" {
		t.Fatal("want only the server that was asked for: ", got.get())
	}
	for _, m := range f.askedSoFar() {
		equal(t, "it asks again from where it was", m.After, eventID(3))
	}
	if errs.len() != 1 || !isCode(errs.get()[0], "teapot") || f.connections() != 2 {
		t.Fatal(f.connections(), errs.get())
	}
}

func TestResyncThatCannotBeHandedOver(t *testing.T) {
	for name, opts := range map[string]StreamOptions{
		"key may not read servers": {OnResync: func([]Server) { t.Error("handed over") }},
		"nobody listens":           {},
	} {
		f := newFake(t)
		f.subscribed = func(c *fakeConn, _ subscribeMessage) {
			c.send(`{"type":"resync_required","cursor":"` + eventID(9) + `"}`)
		}
		f.rest = func(w http.ResponseWriter, _ *http.Request) {
			answer(w, 403, `{"error":"missing_scope","message":"no"}`)
		}
		var errs log[error]
		opts.OnError = errs.add
		s := f.quick(opts)
		follow(t, s, nil)
		until(t, name, func() bool { return s.Cursor() == eventID(9) })
		if errs.len() != 1 || f.connections() != 1 {
			t.Fatal(name, f.connections(), errs.get())
		}
	}
}

func TestASlowLoopLosesNothing(t *testing.T) {
	f := newFake(t)
	f.subscribed = func(c *fakeConn, m subscribeMessage) {
		c.send(subscribedTo(m.After))
		for n := 1; n <= 12; n++ {
			if eventID(n) > m.After {
				c.send(mapEvent(n))
			}
		}
	}
	var got log[string]
	var errs log[error]
	s := f.quick(StreamOptions{OnError: errs.add})
	s.pace.waiting, s.pace.slowLoop = 4, 30*time.Millisecond
	follow(t, s, func(e Event) {
		if got.len() < 2 {
			time.Sleep(80 * time.Millisecond)
		}
		got.add(mapOf(e))
	})
	until(t, "every event", func() bool { return got.len() == 12 })
	var want []string
	for n := range 12 {
		want = append(want, fmt.Sprintf("m%d", n+1))
	}
	equal(t, "events", got.get(), want)
	var slow, behind int
	for _, err := range errs.get() {
		if errors.Is(err, errBehind) {
			behind++
		} else if strings.Contains(err.Error(), "for one event") {
			slow++
		}
	}
	if slow != 1 || behind != 1 || f.connections() < 2 {
		t.Fatalf("slow %d, behind %d, connections %d: %v", slow, behind, f.connections(), errs.get())
	}
}

type brokenStore struct{}

func (brokenStore) Load(context.Context) (string, error) { return "", nil }
func (brokenStore) Save(context.Context, string) error   { return errors.New("disk full") }

func TestACursorThatCannotBeSavedIsReported(t *testing.T) {
	f := newFake(t)
	f.subscribed = func(c *fakeConn, m subscribeMessage) { c.send(subscribedTo(m.After), mapEvent(1)) }
	var errs log[error]
	s := f.quick(StreamOptions{Cursor: brokenStore{}, OnError: errs.add})
	follow(t, s, nil)
	until(t, "the event is finished all the same", func() bool { return s.Cursor() == eventID(1) })
	until(t, "a report", func() bool { return errs.len() == 2 })
	if !strings.Contains(errs.get()[0].Error(), "disk full") {
		t.Fatal(errs.get())
	}
}

func TestWhichEventsAreAskedFor(t *testing.T) {
	for _, c := range []struct {
		opts   StreamOptions
		has    []EventType
		hasNot []EventType
	}{
		{opts: StreamOptions{}},
		{opts: StreamOptions{Track: TrackServers}},
		{opts: StreamOptions{Events: []EventType{EventOffline}}, has: []EventType{EventOffline}, hasNot: []EventType{EventOnline}},
		{opts: StreamOptions{Track: TrackPlayers}, has: []EventType{EventPlayersJoined, EventPlayersLeft, EventOffline}, hasNot: []EventType{EventScoreboardChanged}},
		{opts: StreamOptions{Track: TrackScores}, has: []EventType{EventPlayersJoined, EventScoreboardChanged, EventRenamed}},
	} {
		s := newFake(t).client.Stream(c.opts)
		asked := toJSON(s.wanted())
		if c.has == nil && asked != "null" {
			t.Errorf("%+v asks for %s, not for everything", c.opts, asked)
		}
		for _, typ := range c.has {
			if !strings.Contains(asked, string(typ)) {
				t.Errorf("%s is not in %s", typ, asked)
			}
		}
		for _, typ := range c.hasNot {
			if strings.Contains(asked, string(typ)) {
				t.Errorf("%s is in %s", typ, asked)
			}
		}
	}
}
