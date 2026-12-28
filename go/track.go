package enum

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"slices"
	"sync"
	"time"
)

// together is how many lists are read at once after connecting.
const together = 5

// tracker keeps servers, and who is on them: read once, then changed by events.
// Only the goroutine of the loop changes it, and any may read.
type tracker struct {
	client *Client
	pace   *pace
	level  Track
	only   []string
	failed func(error)

	mu      sync.RWMutex
	servers []Server
	lists   map[string]PlayerList
	// readFrom is when each list we read was from. An event from before that is
	// in it already.
	readFrom map[string]time.Time

	// longReadAt is when a list too long to be sent was last read.
	longReadAt map[string]time.Time
}

// What we hold is replaced and never written to, so a copy needs only its own
// slices and count: somebody may sort them.

func (s Server) copied() Server {
	s.Capabilities = slices.Clone(s.Capabilities)
	if s.Players != nil {
		players := *s.Players
		s.Players = &players
	}
	return s
}

func (t *tracker) all() []Server {
	t.mu.RLock()
	defer t.mu.RUnlock()
	out := make([]Server, len(t.servers))
	for i, server := range t.servers {
		out[i] = server.copied()
	}
	return out
}

func (t *tracker) server(id string) (Server, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if i := t.index(id); i >= 0 {
		return t.servers[i].copied(), true
	}
	return Server{}, false
}

// index needs mu.
func (t *tracker) index(id string) int {
	return slices.IndexFunc(t.servers, func(s Server) bool { return s.ID == id })
}

func (t *tracker) list(id string) (PlayerList, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	list, ok := t.lists[id]
	list.Players = slices.Clone(list.Players)
	return list, ok
}

func (t *tracker) put(server Server) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if i := t.index(server.ID); i >= 0 {
		t.servers[i] = server
		return
	}
	t.servers = append(t.servers, server)
}

func (t *tracker) remove(id string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.servers = slices.DeleteFunc(t.servers, func(s Server) bool { return s.ID == id })
	delete(t.lists, id)
	delete(t.readFrom, id)
	delete(t.longReadAt, id)
}

func (t *tracker) putList(id string, list PlayerList) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.lists[id] = list
}

// read reads every server, and who is on. No event says that a server was added,
// or that one stopped sending names while nobody moved.
func (t *tracker) read(ctx context.Context) error {
	servers, err := t.client.Servers(ctx)
	if err != nil {
		return err
	}
	servers = only(t.only, servers)
	t.mu.Lock()
	gone := map[string]bool{}
	for _, held := range t.servers {
		gone[held.ID] = true
	}
	for i, server := range servers {
		delete(gone, server.ID)
		// An event is sent a moment before the API shows what it says, so what we
		// hold can be newer.
		if at := t.index(server.ID); at >= 0 && older(server.LastCheckedAt, t.servers[at].LastCheckedAt) {
			label := server.Label
			servers[i] = t.servers[at]
			servers[i].Label = label
		}
	}
	t.servers = servers
	t.mu.Unlock()
	for id := range maps.Keys(gone) {
		t.remove(id)
	}
	if t.level >= TrackPlayers {
		t.readLists(ctx)
	}
	return ctx.Err()
}

// readLists asks only about servers that have somebody on.
func (t *tracker) readLists(ctx context.Context) {
	var ask []string
	for _, server := range t.all() {
		switch {
		case server.Status == StatusUnknown:
			t.take(server.ID, blank(ListUnknown, server))
		case server.Status != StatusOnline:
			t.take(server.ID, blank(ListOffline, server))
		case server.Players != nil && server.Players.Current == 0:
			t.take(server.ID, blank(ListEmpty, server))
		default:
			ask = append(ask, server.ID)
		}
	}
	for ids := range slices.Chunk(ask, together) {
		errs := make([]error, len(ids))
		var reading sync.WaitGroup
		for i, id := range ids {
			reading.Go(func() { errs[i] = t.readList(ctx, id) })
		}
		reading.Wait()
		for _, err := range errs {
			t.failedRead(ctx, err)
		}
	}
}

// failedRead reports a read that failed, unless we are stopping.
func (t *tracker) failedRead(ctx context.Context, err error) {
	if err != nil && ctx.Err() == nil {
		t.failed(err)
	}
}

// apply changes what we hold the way an event says.
func (t *tracker) apply(ctx context.Context, e Event) {
	old := t.applyToServer(ctx, e)
	if t.level >= TrackPlayers {
		t.applyToList(ctx, e, old)
	}
}

// applyToServer returns true for an event that is older than what we read.
func (t *tracker) applyToServer(ctx context.Context, e Event) (old bool) {
	now, ok := t.server(e.Server.ID)
	if !ok {
		t.failedRead(ctx, t.readServer(ctx, e))
		return false
	}
	now.Label = e.Server.Label // as it is now, also in an old event
	if old = older(e.RecordedAt, now.LastCheckedAt); old {
		t.put(now)
		return true
	}
	switch data := e.Data.(type) {
	case Online: // it does not say the rest
		t.failedRead(ctx, t.readServer(ctx, e))
		return false
	case Offline:
		now.Status, now.Players, now.LastOnlineAt = StatusOffline, nil, e.OccurredAt
		if data.Reason == ReasonSleeping {
			now.Status = StatusSleeping
		}
	case MapChanged:
		now.Map = data.Current
	case ModeChanged:
		now.Mode = data.Current
	case VersionChanged:
		now.Version = data.Current
	case Renamed:
		now.Name = data.Current
	case PlayersChanged:
		if now.Players == nil {
			t.failedRead(ctx, t.readServer(ctx, e))
			return false
		}
		now.Players.Current = data.Players
	default: // a changed count has an event of its own
		t.put(now)
		return false
	}
	now.LastCheckedAt = e.RecordedAt
	t.put(now)
	return false
}

// readServer reads the server of an event, no older than the event. An event is
// sent a moment before the state it describes is saved, so the first answer can
// be too early.
func (t *tracker) readServer(ctx context.Context, e Event) error {
	_, online := e.Data.(Online)
	for wait := t.pace.early; ; wait *= 2 {
		server, err := t.client.Server(ctx, e.Server.ID)
		if refused, ok := errors.AsType[*Error](err); ok && refused.Status == http.StatusNotFound {
			t.remove(e.Server.ID)
			return nil
		}
		if err != nil {
			if held, ok := t.server(e.Server.ID); ok && online {
				held.Status, held.LastCheckedAt = StatusOnline, e.RecordedAt
				t.put(held)
			}
			return err
		}
		early := older(server.LastCheckedAt, e.OccurredAt)
		if early && wait <= 4*t.pace.early {
			if err := sleep(ctx, wait); err != nil {
				return err
			}
			continue
		}
		if early && online {
			server.Status = StatusOnline
		}
		t.put(server)
		return nil
	}
}

func (t *tracker) applyToList(ctx context.Context, e Event, old bool) {
	id := e.Server.ID
	server, ok := t.server(id)
	if !ok {
		return // no longer in the project
	}
	list, ok := t.list(id)
	switch data := e.Data.(type) {
	case Offline:
		if !old {
			t.putList(id, blank(ListOffline, server))
		}
		return
	case Online:
		if !old {
			t.failedRead(ctx, t.readListAfter(ctx, id, e.OccurredAt))
		}
		return
	default:
		if !ok {
			t.failedRead(ctx, t.readList(ctx, id))
			return
		}
	case PlayersChanged:
		if list.State == ListCountOnly {
			list.Count = &data.Players
			t.putList(id, list)
		}
	case PlayersJoined:
		t.moved(ctx, e, list, data.Names, data.Players, join)
	case PlayersLeft:
		t.moved(ctx, e, list, data.Names, data.Players, leave)
	case ScoreboardChanged:
		t.scored(ctx, e, list, data)
	}
}

func join(players []Player, name string, at time.Time) []Player {
	if slices.ContainsFunc(players, named(name)) {
		return players // those with the same name are one row
	}
	end := slices.IndexFunc(players, Player.isBot)
	if end < 0 {
		end = len(players)
	}
	return slices.Insert(players, end, Player{Name: name, JoinedAt: at})
}

func leave(players []Player, name string, _ time.Time) []Player {
	return slices.DeleteFunc(players, named(name))
}

func named(name string) func(Player) bool {
	return func(p Player) bool { return p.Name == name && !p.isBot() }
}

func (p Player) isBot() bool { return p.Bot != nil && *p.Bot }

// moved is people who joined or left. Without names the list is read again,
// unless it has none anyway.
func (t *tracker) moved(ctx context.Context, e Event, list PlayerList, names []string, count int, move func([]Player, string, time.Time) []Player) {
	id := e.Server.ID
	if !t.isNews(id, e) {
		return
	}
	nameless := list.State == ListCountOnly || list.State == ListHidden
	switch {
	case names == nil && nameless:
	case names == nil, list.State != ListKnown && list.State != ListEmpty:
		t.failedRead(ctx, t.readListAfter(ctx, id, e.OccurredAt))
		return
	default:
		for _, name := range names {
			list.Players = move(list.Players, name, e.OccurredAt)
		}
		list.State = ListKnown
		if count == 0 {
			list.State, list.Players = ListEmpty, nil
		}
	}
	list.Count, list.AsOf = &count, e.OccurredAt
	t.putList(id, list)
}

// scored is a scoreboard, which is the whole list. Without rows it was too long
// to send.
func (t *tracker) scored(ctx context.Context, e Event, list PlayerList, data ScoreboardChanged) {
	id := e.Server.ID
	if t.level < TrackScores || !t.isNews(id, e) {
		return
	}
	if data.Rows == nil {
		if time.Since(t.longReadAt[id]) >= t.pace.longList {
			t.longReadAt[id] = time.Now()
			t.failedRead(ctx, t.readListAfter(ctx, id, e.OccurredAt))
		}
		return
	}
	list.State, list.Count, list.Players, list.AsOf = ListKnown, &data.Players, slices.Clone(data.Rows), e.OccurredAt
	if data.Players == 0 {
		list.State, list.Players = ListEmpty, nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.lists[id], t.readFrom[id] = list, e.OccurredAt
}

func (t *tracker) isNews(id string, e Event) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return e.OccurredAt.After(t.readFrom[id])
}

// readListAfter reads a list that is not from before at. What we hold is wrong
// by then, so without a new one the list is unknown, and the next event reads it
// again.
func (t *tracker) readListAfter(ctx context.Context, id string, at time.Time) error {
	at = at.Truncate(time.Second) // a list is dated in whole seconds
	for wait := t.pace.early; ; wait *= 2 {
		if err := t.readList(ctx, id); err != nil {
			return err
		}
		list, _ := t.list(id)
		if list.State != ListOffline && list.State != ListUnknown && !list.AsOf.Before(at) {
			return nil
		}
		if wait > 4*t.pace.early {
			t.putList(id, PlayerList{State: ListUnknown})
			return nil
		}
		if err := sleep(ctx, wait); err != nil {
			return err
		}
	}
}

func (t *tracker) readList(ctx context.Context, id string) error {
	list, err := t.client.Players(ctx, id)
	if err != nil {
		t.putList(id, PlayerList{State: ListUnknown})
		return err
	}
	t.take(id, list)
	return nil
}

// take keeps a list, unless events have taken ours further already.
func (t *tracker) take(id string, list PlayerList) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if older(list.AsOf, t.lists[id].AsOf) {
		return
	}
	if t.level < TrackScores {
		list.Players = namesOnly(list.Players)
	}
	t.lists[id], t.readFrom[id] = list, list.AsOf
}

// namesOnly takes out what joins and leaves say nothing about, because it would
// only get old.
func namesOnly(players []Player) []Player {
	var out []Player
	for _, p := range players {
		if !p.isBot() {
			out = append(out, Player{Name: p.Name, JoinedAt: p.JoinedAt})
		}
	}
	return out
}

func blank(state ListState, server Server) PlayerList {
	list := PlayerList{State: state, AsOf: server.LastCheckedAt}
	if server.Players != nil {
		list.Max = &server.Players.Max
	}
	if state == ListEmpty {
		list.Count = new(int)
	}
	return list
}

// older is false when either time is not known.
func older(a, b time.Time) bool { return !a.IsZero() && !b.IsZero() && a.Before(b) }
