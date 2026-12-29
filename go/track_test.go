package enum

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
)

// world is an API whose servers, lists and events the test decides.
type world struct {
	*fake
	s       *Stream
	servers map[string]string // the REST answers, by id
	lists   map[string]string
	order   []string
	conn    chan *fakeConn
	live    *fakeConn
	n, sent int
	seen    log[Event]
	errs    log[error]
}

func serverJSON(id, status, players string, second int, more string) string {
	return fmt.Sprintf(`{"id":%q,"status":%q,"players":%s,"lastCheckedAt":%s,"chartUrl":"https://x/c.png","capabilities":["player_list"]%s}`, id, status, players, toJSON(at(second)), more)
}

func listJSON(state string, second int, count int, rows ...string) string {
	return fmt.Sprintf(`{"state":%q,"count":%d,"max":10,"players":[%s],"asOf":%s}`, state, count, strings.Join(rows, ","), toJSON(at(second)))
}

func row(name, more string) string {
	return fmt.Sprintf(`{"name":%q,"joinedAt":null,"score":null,"pingMs":null,"team":null,"bot":null%s}`, name, more)
}

// newWorld has the server s and what else is given.
func newWorld(t *testing.T, track Track, servers, lists map[string]string) *world {
	w := &world{fake: newFake(t), servers: servers, lists: lists, conn: make(chan *fakeConn, 9)}
	for id := range servers {
		w.order = append(w.order, id)
	}
	slices.Sort(w.order)
	w.subscribed = func(c *fakeConn, m subscribeMessage) {
		c.send(subscribedTo(m.After))
		if c.said == 1 {
			w.conn <- c
		}
	}
	w.rest = func(rw http.ResponseWriter, r *http.Request) {
		w.mu.Lock()
		defer w.mu.Unlock()
		path := strings.Split(r.URL.Path, "/")[3:]
		var body string
		switch {
		case len(path) == 0:
			var all []string
			for _, id := range w.order {
				all = append(all, w.servers[id])
			}
			body = `{"servers":[` + strings.Join(all, ",") + `],"nextCursor":null}`
		case len(path) == 2:
			body = w.lists[path[0]]
		default:
			body = w.servers[path[0]]
		}
		if body == "" {
			answer(rw, 404, `{"error":"not_found","message":"No such server."}`)
			return
		}
		answer(rw, 200, body)
	}
	connected := make(chan struct{}, 9)
	w.s = w.quick(StreamOptions{Track: track, OnError: w.errs.add, OnConnect: func() { connected <- struct{}{} }})
	follow(t, w.s, w.seen.add)
	<-connected
	w.live = <-w.conn
	return w
}

func (w *world) event(second int, typ, data string) { w.eventOn("s", second, typ, data) }

func (w *world) eventOn(id string, second int, typ, data string) {
	w.n++
	w.sent++
	w.live.send(eventOf(w.n, second, id, typ, data))
}

func (w *world) handled() {
	w.t.Helper()
	until(w.t, "the events are handled", func() bool { return w.seen.len() == w.sent })
}

func (w *world) rosterReads() (n int) {
	for _, path := range w.readsSoFar() {
		if strings.HasSuffix(path, "/players") {
			n++
		}
	}
	return n
}

func (w *world) names(id string) string {
	var names []string
	for _, p := range w.s.Players(id).Players {
		names = append(names, p.Name)
	}
	return strings.Join(names, " ")
}

func TestServersAreReadOnceAndThenChangedByEvents(t *testing.T) {
	w := newWorld(t, TrackServers, map[string]string{"s": serverJSON("s", "online", `{"current":1,"max":10}`, 10, `,"map":"now","label":"mine"`)}, nil)
	get := func() Server { s, _ := w.s.Server("s"); return s }
	equal(t, "filled when it says it is connected", get().Map, "now")

	w.event(5, "server.map_changed", `{"previous":null,"current":"old"}`) // older than what we read
	w.event(5, "server.offline", `{"reason":"unreachable"}`)
	w.handled()
	equal(t, "map", get().Map, "now")
	equal(t, "status", get().Status, "online")
	equal(t, "the label is always as it is now", get().Label, "")

	w.event(11, "server.players_changed", `{"previousPlayers":1,"players":0}`)
	w.event(12, "server.map_changed", `{"previous":"now","current":"next"}`)
	w.event(12, "server.mode_changed", `{"previous":null,"current":"duel"}`)
	w.event(12, "server.version_changed", `{"previous":null,"current":"2"}`)
	w.event(12, "server.renamed", `{"previous":null,"current":"New"}`)
	w.event(12, "server.first_player", `{"players":1,"emptySince":"2026-01-01T00:00:00Z"}`)
	w.event(13, "server.exploded", `{}`)
	w.handled()
	s := get()
	equal(t, "players", s.Players, PlayerCount{Current: 0, Max: 10})
	equal(t, "texts", []string{s.Map, s.Mode, s.Version, s.Name}, []string{"next", "duel", "2", "New"})

	w.event(14, "server.offline", `{"reason":"sleeping"}`)
	w.handled()
	equal(t, "status", get().Status, "sleeping")
	if get().Players != nil {
		t.Fatal("a count for a server that is off")
	}
	equal(t, "reads", w.readsSoFar(), []string{"GET /v1/servers?limit=200"})

	// Back online, and a server added since: the event does not say the rest.
	w.set(func() {
		w.servers["s"] = serverJSON("s", "online", `{"current":5,"max":10}`, 30, "")
		w.servers["new"] = serverJSON("new", "online", "null", 30, "")
	})
	w.event(20, "server.online", `{}`)
	w.eventOn("new", 21, "server.map_changed", `{"previous":null,"current":"x"}`)
	w.eventOn("gone", 22, "server.map_changed", `{"previous":null,"current":"x"}`)
	w.handled()
	equal(t, "players", get().Players.Current, 5)
	equal(t, "servers", len(w.s.Servers()), 2)
	equal(t, "reads", w.readsSoFar()[1:], []string{"GET /v1/servers/s", "GET /v1/servers/new", "GET /v1/servers/gone"})
	if w.errs.len() != 0 {
		t.Fatal(w.errs.get())
	}
}

func TestAStateReadTooSoonIsReadAgain(t *testing.T) {
	w := newWorld(t, TrackServers, map[string]string{"s": serverJSON("s", "offline", "null", 10, "")}, nil)
	time.AfterFunc(8*time.Millisecond, func() {
		w.set(func() { w.servers["s"] = serverJSON("s", "online", `{"current":0,"max":10}`, 20, "") })
	})
	w.event(20, "server.online", `{}`)
	w.handled()
	s, _ := w.s.Server("s")
	equal(t, "status", s.Status, "online")

	// It never comes. The event still says that the server is up.
	w.event(30, "server.offline", `{"reason":"unreachable"}`)
	w.set(func() { w.servers["s"] = serverJSON("s", "offline", "null", 31, "") })
	w.event(40, "server.online", `{}`)
	w.handled()
	s, _ = w.s.Server("s")
	equal(t, "status", s.Status, "online")
}

func TestAFailedReadKeepsWhatTheEventSays(t *testing.T) {
	w := newWorld(t, TrackServers, map[string]string{"s": serverJSON("s", "offline", "null", 10, "")}, nil)
	w.set(func() { w.servers["s"] = "not json" })
	w.event(20, "server.online", `{}`)
	w.handled()
	s, _ := w.s.Server("s")
	equal(t, "status", s.Status, "online")
	if w.errs.len() != 1 {
		t.Fatal(w.errs.get())
	}
}

func TestTrackingNeedsAKeyThatMayReadServers(t *testing.T) {
	f := newFake(t)
	f.subscribed = func(c *fakeConn, m subscribeMessage) { c.send(subscribedTo(m.After), mapEvent(1)) }
	f.rest = func(w http.ResponseWriter, _ *http.Request) {
		answer(w, 403, `{"error":"missing_scope","message":"This key may not read servers."}`)
	}
	s := f.quick(StreamOptions{Track: TrackServers})
	for event, err := range s.Events(t.Context()) {
		if !isCode(err, "missing_scope") {
			t.Fatal("got an event without the servers: ", event, err)
		}
	}
	equal(t, "cursor", s.Cursor(), "")
}

func TestNoticesServersYouAddedOrRemoved(t *testing.T) {
	f := newFake(t)
	ids := `{"id":"a","status":"offline"},{"id":"b","status":"offline"}`
	f.rest = func(w http.ResponseWriter, _ *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		answer(w, 200, `{"servers":[`+ids+`],"nextCursor":null}`)
	}
	var sizes log[int]
	s := f.quick(StreamOptions{Track: TrackPlayers, OnServers: func(servers []Server) { sizes.add(len(servers)) }})
	s.pace.heartbeat, s.pace.silence, s.pace.readAgain = 20*time.Millisecond, 10*time.Second, 30*time.Millisecond
	follow(t, s, nil)
	until(t, "both", func() bool { return len(s.Servers()) == 2 })
	equal(t, "b", s.Players("b").State, "offline")
	f.set(func() { ids = `{"id":"a","status":"offline"}` })
	until(t, "b is gone", func() bool { return len(s.Servers()) == 1 })
	until(t, "its list too", func() bool { return s.Players("b").State == ListUnknown })
	if sizes.get()[0] != 2 {
		t.Fatal(sizes.get())
	}
}

func TestPlayersAreReadOnceAndThenChangedByEvents(t *testing.T) {
	w := newWorld(t, TrackPlayers, map[string]string{
		"s":     serverJSON("s", "online", `{"current":2,"max":10}`, 10, ""),
		"empty": serverJSON("empty", "online", `{"current":0,"max":10}`, 10, ""),
		"off":   serverJSON("off", "offline", "null", 10, ""),
		"new":   `{"id":"new","status":"unknown","lastCheckedAt":null}`,
	}, map[string]string{"s": listJSON("known", 10, 2, row("ann", `,"score":3,"pingMs":20`), row("bob", ""), row("Sarge", `,"bot":true`))})
	equal(t, "filled when it says it is connected", w.names("s"), "ann bob")
	if w.s.Players("s").Players[0].Score != nil {
		t.Fatal("a score that nothing keeps up to date")
	}
	equal(t, "states", []ListState{w.s.Players("empty").State, w.s.Players("off").State, w.s.Players("new").State, w.s.Players("nope").State},
		[]ListState{ListEmpty, ListOffline, ListUnknown, ListUnknown})
	equal(t, "empty is 0", w.s.Players("empty").Count, 0)
	if w.s.Players("off").Count != nil {
		t.Fatal("offline is not 0")
	}

	w.event(10, "server.players_joined", `{"names":["cid"],"count":1,"players":2}`) // from before the list
	w.event(20, "server.players_left", `{"names":["ann","nobody"],"count":2,"players":2}`)
	w.event(20, "server.players_joined", `{"names":["bob","dan"],"count":2,"players":2}`) // bob is a row already
	w.handled()
	equal(t, "names", w.names("s"), "bob dan")
	list := w.s.Players("s")
	equal(t, "count", list.Count, 2)
	equal(t, "joined", list.Players[1].JoinedAt, at(20))

	// What we hand out is yours to change.
	slices.Reverse(list.Players)
	s, _ := w.s.Server("s")
	*s.Players = PlayerCount{}
	equal(t, "names", w.names("s"), "bob dan")
	s, _ = w.s.Server("s")
	equal(t, "count", s.Players, PlayerCount{Current: 2, Max: 10})

	w.event(30, "server.players_left", `{"names":["bob","dan"],"count":2,"players":0}`)
	w.handled()
	equal(t, "state", w.s.Players("s").State, "empty")
	equal(t, "list reads", w.rosterReads(), 1)
}

func TestWithoutNamesTheListIsReadAgain(t *testing.T) {
	w := newWorld(t, TrackPlayers, map[string]string{"s": serverJSON("s", "online", `{"current":1,"max":99}`, 10, "")},
		map[string]string{"s": listJSON("known", 10, 1, row("ann", ""))})
	w.set(func() { w.lists["s"] = listJSON("known", 20, 2, row("bob", ""), row("cid", "")) })
	w.event(20, "server.players_left", `{"names":null,"count":25,"players":2}`)
	w.event(20, "server.players_joined", `{"names":null,"count":30,"players":2}`)
	w.handled()
	equal(t, "names", w.names("s"), "bob cid")
	equal(t, "once for both", w.rosterReads(), 2)

	w.set(func() { w.lists["s"] = listJSON("hidden", 30, 31) })
	w.event(30, "server.players_joined", `{"names":null,"count":1,"players":31}`)
	w.event(40, "server.players_joined", `{"names":null,"count":1,"players":32}`)
	w.handled()
	list := w.s.Players("s")
	equal(t, "hidden", []any{list.State, list.Count, len(list.Players)}, []any{"hidden", 32, 0})
	equal(t, "hidden names are not asked for again and again", w.rosterReads(), 3)

	// Shown again.
	w.set(func() { w.lists["s"] = listJSON("known", 50, 1, row("dan", "")) })
	w.event(50, "server.players_left", `{"names":["bob"],"count":1,"players":1}`)
	w.handled()
	equal(t, "names", w.names("s"), "dan")

	// A list that stays older than the event would be missing people.
	w.event(60, "server.players_joined", `{"names":null,"count":30,"players":31}`)
	w.handled()
	equal(t, "state", w.s.Players("s").State, "unknown")
}

func TestCountOnly(t *testing.T) {
	w := newWorld(t, TrackPlayers, map[string]string{"s": serverJSON("s", "online", `{"current":4,"max":99}`, 10, "")},
		map[string]string{"s": listJSON("count_only", 10, 4)})
	w.event(20, "server.players_changed", `{"previousPlayers":4,"players":0}`)
	w.handled()
	list := w.s.Players("s")
	equal(t, "count", []any{list.State, list.Count}, []any{"count_only", 0})
	equal(t, "list reads", w.rosterReads(), 1)
}

func TestAServerThatComesBackHasItsNewList(t *testing.T) {
	w := newWorld(t, TrackPlayers, map[string]string{"s": serverJSON("s", "online", `{"current":1,"max":10}`, 10, "")},
		map[string]string{"s": listJSON("known", 10, 1, row("ann", ""))})
	w.event(20, "server.offline", `{"reason":"unreachable"}`)
	w.handled()
	equal(t, "off", []any{w.s.Players("s").State, w.names("s")}, []any{"offline", ""})

	w.set(func() { w.servers["s"] = serverJSON("s", "online", `{"current":1,"max":10}`, 60, "") })
	time.AfterFunc(8*time.Millisecond, func() { // a moment after the event
		w.set(func() { w.lists["s"] = listJSON("known", 60, 1, row("bob", "")) })
	})
	w.event(60, "server.online", `{}`)
	w.handled()
	equal(t, "names", w.names("s"), "bob")

	// Old news, caught up on, does not take the list away.
	w.event(30, "server.offline", `{"reason":"unreachable"}`)
	w.event(31, "server.online", `{}`)
	w.handled()
	equal(t, "names", w.names("s"), "bob")

	// The new list never comes: unknown, not whoever was on before.
	w.event(70, "server.offline", `{"reason":"unreachable"}`)
	w.set(func() { w.servers["s"] = serverJSON("s", "online", `{"current":1,"max":10}`, 80, "") })
	w.event(80, "server.online", `{}`)
	w.handled()
	equal(t, "nobody knows", []any{w.s.Players("s").State, w.names("s")}, []any{"unknown", ""})
}

func TestScores(t *testing.T) {
	w := newWorld(t, TrackScores, map[string]string{"s": serverJSON("s", "online", `{"current":2,"max":10}`, 10, "")},
		map[string]string{"s": listJSON("known", 10, 1, row("ann", `,"score":3`), row("Sarge", `,"bot":true`))})
	scores := func() string {
		var out []string
		for _, p := range w.s.Players("s").Players {
			out = append(out, p.Name+"="+toJSON(p.Score))
		}
		return strings.Join(out, " ")
	}
	equal(t, "scores", scores(), "ann=3 Sarge=null")
	w.event(20, "server.players_joined", `{"names":["bob"],"count":1,"players":2}`)
	w.handled()
	equal(t, "bots stay last", scores(), "ann=3 bob=null Sarge=null")

	w.event(20, "server.scoreboard_changed", `{"rows":[`+row("bob", `,"score":0`)+`,`+row("ann", `,"score":-9`)+`],"players":2}`)
	w.event(15, "server.scoreboard_changed", `{"rows":[`+row("ann", `,"score":4`)+`],"players":1}`) // older than what we hold
	w.handled()
	equal(t, "0 is a score", scores(), "bob=0 ann=-9")
	equal(t, "list reads", w.rosterReads(), 1)

	// Too long to send: read, but not with every check.
	w.set(func() { w.lists["s"] = listJSON("known", 30, 2, row("cid", ""), row("dan", "")) })
	w.event(30, "server.scoreboard_changed", `{"rows":null,"players":120}`)
	w.event(40, "server.scoreboard_changed", `{"rows":null,"players":120}`)
	w.handled()
	equal(t, "names", w.names("s"), "cid dan")
	equal(t, "list reads", w.rosterReads(), 2)

	w.event(50, "server.scoreboard_changed", `{"rows":[],"players":0}`)
	w.handled()
	equal(t, "state", w.s.Players("s").State, "empty")
}

func TestAfterADropTheListsAreReadAgain(t *testing.T) {
	w := newWorld(t, TrackPlayers, map[string]string{"s": serverJSON("s", "online", `{"current":1,"max":10}`, 10, "")},
		map[string]string{"s": listJSON("known", 10, 1, row("ann", ""))})
	// An event can be ahead of what the API shows. Reading must not go back.
	w.event(20, "server.map_changed", `{"previous":null,"current":"new"}`)
	w.handled()
	w.set(func() { w.lists["s"] = listJSON("known", 30, 1, row("bob", "")) })
	_ = w.live.CloseNow()
	<-w.conn
	until(t, "the new list", func() bool { return w.names("s") == "bob" })
	s, _ := w.s.Server("s")
	equal(t, "map", s.Map, "new")
}

func TestReadingWhileItChanges(t *testing.T) {
	w := newWorld(t, TrackScores, map[string]string{"s": serverJSON("s", "online", `{"current":1,"max":10}`, 10, "")},
		map[string]string{"s": listJSON("known", 10, 1, row("ann", ""))})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for w.seen.len() < 40 { // the race detector looks on
			for _, server := range w.s.Servers() {
				server.Capabilities[0] = "mine"
				list := w.s.Players(server.ID)
				slices.SortFunc(list.Players, func(a, b Player) int { return strings.Compare(b.Name, a.Name) })
			}
		}
	}()
	for n := range 20 {
		w.event(20+n, "server.players_joined", fmt.Sprintf(`{"names":["p%d"],"count":1,"players":%d}`, n, n+2))
		w.event(20+n, "server.players_changed", fmt.Sprintf(`{"previousPlayers":%d,"players":%d}`, n+1, n+2))
	}
	w.handled()
	<-done
	equal(t, "players", len(w.s.Players("s").Players), 21)
	equal(t, "capability", w.s.Servers()[0].Capabilities[0], "player_list")
}

// A server can stop sending names while nobody moves, and no event says so.
func TestListsAreReadAgainNowAndThen(t *testing.T) {
	f := newFake(t)
	list := listJSON("known", 10, 1, row("ann", ""))
	f.rest = func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		if strings.HasSuffix(r.URL.Path, "/players") {
			answer(w, 200, list)
			return
		}
		answer(w, 200, `{"servers":[`+serverJSON("s", "online", `{"current":1,"max":10}`, 10, "")+`],"nextCursor":null}`)
	}
	s := f.quick(StreamOptions{Track: TrackPlayers})
	s.pace.heartbeat, s.pace.silence, s.pace.readAgain = 20*time.Millisecond, 10*time.Second, 30*time.Millisecond
	follow(t, s, nil)
	until(t, "the names", func() bool { return len(s.Players("s").Players) == 1 })
	f.set(func() { list = listJSON("count_only", 20, 1) })
	until(t, "the list without names", func() bool { return s.Players("s").State == ListCountOnly })
}
