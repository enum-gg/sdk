package enum

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

// Track is what a Stream keeps up to date for you. Each one includes those
// before it.
type Track int

const (
	// TrackNothing gives you the events and no more.
	TrackNothing Track = iota
	// TrackServers keeps the state of your servers, for Stream.Servers and
	// Stream.Server.
	TrackServers
	// TrackPlayers also keeps who is on, for Stream.Players.
	TrackPlayers
	// TrackScores also keeps each player's score, ping and team, and the bots, as
	// far as the game says. It is a message per server per check, so leave it out
	// if you only show names.
	TrackScores
)

// StreamOptions are the settings of a Stream. The zero value is every server in
// the project, and every type of event but the three with player names.
//
// The functions are called by the goroutine that runs your loop, between two
// events. So they need no lock for what they share with the loop, and events
// wait for them.
type StreamOptions struct {
	// Servers are the IDs to follow. Nil is every server in the project, also
	// those added later.
	Servers []string
	// Events are the types you want. EventPlayersJoined, EventPlayersLeft and
	// EventScoreboardChanged come only if they are named here or tracked. Leave it
	// nil with Track, which chooses for itself.
	Events []EventType
	// Cursor is where to remember the last finished event, such as
	// FileCursor("cursor.txt"). Without one, a restart starts from now.
	Cursor CursorStore
	// Track is what to keep up to date. The key must be allowed to read servers.
	Track Track

	// OnConnect is called when the stream is connected, or connected again.
	// Missed events follow. What you track is filled in by then.
	OnConnect func()
	// OnServers is called when tracked servers were read again: when it
	// connects, and every 10 minutes to notice servers you added or removed.
	OnServers func([]Server)
	// OnDisconnect is called when the connection is lost. It comes back by
	// itself.
	OnDisconnect func(error)
	// OnResync is called when you were away longer than the 7 days of events that
	// Enum keeps. It gets the servers as they are now, so that you can correct
	// what you show.
	OnResync func([]Server)
	// OnError is called for what went wrong and is being tried again. Without it,
	// it goes to slog.
	OnError func(error)
}

// Stream is one live connection that looks after itself. Get one from
// Client.Stream and read it with Events. The other methods are safe to call from
// any goroutine.
type Stream struct {
	client *Client
	opts   StreamOptions
	pace   pace
	held   *tracker
	busy   atomic.Bool

	mu     sync.Mutex
	cursor string

	// The rest belongs to the goroutine that runs the loop.
	done   recent
	readAt time.Time
	told   map[string]bool
}

// pace is every wait, so that tests need not sit through them.
type pace struct {
	connect   time.Duration // to open, and then to be subscribed
	heartbeat time.Duration
	silence   time.Duration // after a heartbeat, before the connection counts as dead
	firstWait time.Duration // before connecting again, and it doubles
	mostWait  time.Duration
	tryLater  time.Duration // the least when the API says that it is busy
	readAgain time.Duration // no event says that a server was added or removed
	slowLoop  time.Duration
	early     time.Duration // before reading a state again that is older than its event
	longList  time.Duration // between two reads of a list too long to be sent
	waiting   int           // messages that may wait for the loop
}

var usualPace = pace{
	connect: 20 * time.Second, heartbeat: time.Minute, silence: 20 * time.Second,
	firstWait: time.Second, mostWait: 30 * time.Second, tryLater: 10 * time.Second,
	readAgain: 10 * time.Minute, slowLoop: time.Minute,
	early: 250 * time.Millisecond, longList: time.Minute, waiting: 10_000,
}

const (
	closeKeyGone  = websocket.StatusCode(4001)
	closeTryLater = websocket.StatusTryAgainLater
)

// Stream makes a stream. It connects when you read its Events.
func (c *Client) Stream(opts StreamOptions) *Stream {
	s := &Stream{client: c, opts: opts, pace: usualPace, told: map[string]bool{}}
	s.held = &tracker{
		client: c, pace: &s.pace, level: opts.Track, only: opts.Servers, failed: s.report,
		lists: map[string]PlayerList{}, readFrom: map[string]time.Time{}, longReadAt: map[string]time.Time{},
	}
	return s
}

// Events connects and gives each event as it happens, one at a time and in
// order. It connects again by itself, and catches up on what it missed.
//
//	for event, err := range stream.Events(ctx) {
//		if err != nil {
//			return err
//		}
//		...
//	}
//
// An event is finished when your loop asks for the next one, and only then is
// the cursor saved. If the program crashes, or you leave the loop with break or
// return, the event you were at comes again next time.
//
// There is an error only when going on is of no use, such as a key that was
// refused, and it is the last thing you get. Cancel ctx to stop: the event you
// are at still counts as finished, and there is no error.
func (s *Stream) Events(ctx context.Context) iter.Seq2[Event, error] {
	return func(yield func(Event, error) bool) {
		if !s.busy.CompareAndSwap(false, true) {
			yield(Event{}, errors.New("enum: another loop is reading this stream. Make a stream for each"))
			return
		}
		defer s.busy.Store(false)
		err := s.run(ctx, func(event Event) bool { return yield(event, nil) })
		if ctx.Err() == nil && !errors.Is(err, errLeft) {
			yield(Event{}, err)
		}
	}
}

// Servers is your servers as they are now. It needs Track, and is empty before
// the stream has connected. It is changed before your loop gets the event.
func (s *Stream) Servers() []Server { return s.held.all() }

// Server is one of Servers. ok is false when it is not in the project.
func (s *Stream) Server(id string) (server Server, ok bool) { return s.held.server(id) }

// Players is who is on a server now. It needs TrackPlayers or TrackScores. Like
// Servers, it is changed before your loop gets the event.
func (s *Stream) Players(id string) PlayerList {
	list, ok := s.held.list(id)
	if !ok {
		return PlayerList{State: ListUnknown}
	}
	return list
}

// Cursor is the last event this stream finished, or "".
func (s *Stream) Cursor() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cursor
}

var (
	errLeft   = errors.New("the loop was left")
	errSilent = errors.New("the connection went silent")
	errBehind = errors.New("your loop is slower than the events. Connecting again after the ones that wait. Changes in players sent meanwhile are lost")
)

// run connects again and again. It returns when there is no use in going on.
func (s *Stream) run(ctx context.Context, yield func(Event) bool) error {
	if s.opts.Track != TrackNothing && s.opts.Events != nil {
		return errors.New("enum: Track chooses the events it needs, so leave out StreamOptions.Events")
	}
	if s.opts.Cursor != nil {
		cursor, err := s.opts.Cursor.Load(ctx)
		if err != nil {
			return fmt.Errorf("enum: could not load the cursor: %w", err)
		}
		s.setCursor(cursor)
	}
	wait, everLive := s.pace.firstWait, false
	for {
		live, err := s.session(ctx, yield)
		everLive = everLive || live
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, errLeft) {
			return err
		}
		var least time.Duration
		refused, _ := errors.AsType[*Error](err)
		tryLater := websocket.CloseStatus(err) == closeTryLater
		switch {
		case websocket.CloseStatus(err) == closeKeyGone:
			return &Error{Status: http.StatusUnauthorized, Code: "invalid_key", Message: "The Enum API key was revoked or has expired."}
		case tryLater:
			// The API asks for "a random few" seconds on top.
			least = s.pace.tryLater + rand.N(s.pace.tryLater/2)
		case refused != nil:
			least = refused.RetryAfter
		}
		if live {
			if !tryLater && refused == nil {
				wait = s.pace.firstWait
			}
			if s.opts.OnDisconnect != nil {
				s.opts.OnDisconnect(err)
			}
		} else if refused != nil && hopeless(refused, everLive) {
			return refused
		}
		if !live || refused != nil {
			s.report(err)
		}
		// Spread out, so a restart on our side does not bring everybody back at
		// once.
		if err := sleep(ctx, max(least, wait/2)+rand.N(wait/2)); err != nil {
			return err
		}
		wait = min(wait*2, s.pace.mostWait)
	}
}

// hopeless is a refusal that stays the same however often we ask. Options that
// were accepted before can be refused for a server that has left the project
// since, and it may come back.
func hopeless(e *Error, everLive bool) bool {
	switch e.Status {
	case http.StatusUnauthorized, http.StatusForbidden:
		return true
	case http.StatusBadRequest:
		return !everLive
	}
	return false
}

// message is what the API sends.
type message struct {
	Type    string
	Cursor  string
	Event   json.RawMessage
	Error   string
	Message string

	broken error // it was not JSON
}

// session is one connection, from open to closed. live says whether it got as
// far as being subscribed.
func (s *Stream) session(ctx context.Context, yield func(Event) bool) (live bool, err error) {
	conn, err := s.client.dial(ctx, s.pace.connect)
	if err != nil {
		return false, err
	}
	// The connection is read beside the loop, so that a slow loop does not look
	// like a dead client.
	var lost error
	messages := make(chan *message, s.pace.waiting)
	var listening sync.WaitGroup
	hearing, stop := context.WithCancel(ctx)
	defer func() {
		stop()
		_ = conn.CloseNow()
		listening.Wait()
	}()
	listening.Go(func() {
		defer close(messages)
		lost = s.listen(hearing, conn, messages)
		_ = conn.CloseNow()
	})

	for m := range messages {
		switch {
		case ctx.Err() != nil:
			return live, ctx.Err()
		case m.broken != nil:
			s.report(m.broken)
			continue
		case live:
		case m.Type == "error":
			return false, &Error{Status: http.StatusBadRequest, Code: m.Error, Message: m.Message}
		default:
			if s.opts.Track != TrackNothing {
				if err := s.read(ctx); err != nil {
					return false, err
				}
			}
			live = true
			if s.opts.OnConnect != nil {
				s.opts.OnConnect()
			}
		}
		if err := s.handle(ctx, m, yield); err != nil {
			return live, err
		}
	}
	if errors.Is(lost, errBehind) {
		s.reportOnce("behind", fmt.Errorf("enum: %w", lost))
	}
	return live, lost
}

// listen subscribes and passes on what comes, until the connection is gone.
func (s *Stream) listen(ctx context.Context, conn *websocket.Conn, out chan<- *message) error {
	ctx, cancel := context.WithCancelCause(ctx)
	quiet := time.AfterFunc(s.pace.connect, func() { cancel(errSilent) })
	var beating sync.WaitGroup
	defer func() {
		cancel(nil)
		beating.Wait()
		quiet.Stop()
	}()
	if err := s.subscribe(ctx, conn, s.Cursor()); err != nil {
		return reason(ctx, err)
	}
	// A connection can die without either side being told. Subscribing again
	// changes nothing and is always answered, so silence means it is gone. The
	// answer also moves the cursor on while nothing happens.
	beating.Go(func() {
		tick := time.NewTicker(s.pace.heartbeat)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
			quiet.Reset(s.pace.silence)
			if err := s.subscribe(ctx, conn, ""); err != nil {
				cancel(err)
				return
			}
		}
	})
	for {
		_, raw, err := conn.Read(ctx)
		if err != nil {
			return reason(ctx, err)
		}
		quiet.Stop()
		m := &message{}
		if err := json.Unmarshal(raw, m); err != nil {
			m = &message{broken: fmt.Errorf("enum: the API sent a message we cannot read: %w", err)}
		}
		select {
		case out <- m:
		default:
			return errBehind // the cursor stays before this one, so it comes again
		}
	}
}

// reason is why ctx was cancelled, when that is what broke the connection.
func reason(ctx context.Context, err error) error {
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	return err
}

func (s *Stream) subscribe(ctx context.Context, conn *websocket.Conn, after string) error {
	raw, err := json.Marshal(struct {
		Type    string      `json:"type"`
		Servers []string    `json:"servers"`
		Events  []EventType `json:"events"`
		After   string      `json:"after,omitempty"`
	}{"subscribe", s.opts.Servers, s.wanted(), after})
	if err != nil {
		return err
	}
	return conn.Write(ctx, websocket.MessageText, raw)
}

// wanted is what to subscribe to. Nil is every type but the three that must be
// named, so to get one of those we name the rest too.
func (s *Stream) wanted() []EventType {
	if s.opts.Track < TrackPlayers {
		return s.opts.Events
	}
	types := []EventType{
		EventOnline, EventOffline, EventMapChanged, EventModeChanged, EventVersionChanged,
		EventRenamed, EventFirstPlayer, EventPlayersChanged, EventPlayersJoined, EventPlayersLeft,
	}
	if s.opts.Track == TrackScores {
		types = append(types, EventScoreboardChanged)
	}
	return types
}

// handle acts on one message. After an error nothing more counts as handled, so
// it all comes again.
func (s *Stream) handle(ctx context.Context, m *message, yield func(Event) bool) error {
	switch m.Type {
	case "subscribed":
		if s.opts.Track != TrackNothing && time.Since(s.readAt) > s.pace.readAgain {
			if err := s.read(ctx); err != nil && ctx.Err() == nil {
				s.report(err)
			}
		}
		s.finished(ctx, m.Cursor)
	case "event":
		return s.event(ctx, m.Event, yield)
	case "resync_required":
		return s.resync(ctx, m.Cursor)
	case "error":
		s.report(&Error{Status: http.StatusBadRequest, Code: m.Error, Message: m.Message})
	}
	return nil
}

func (s *Stream) event(ctx context.Context, raw json.RawMessage, yield func(Event) bool) error {
	var event Event
	if err := json.Unmarshal(raw, &event); err != nil {
		s.report(fmt.Errorf("enum: the API sent an event we cannot read: %w", err))
		return nil
	}
	if s.done.has(event.ID) {
		return nil
	}
	if s.opts.Track != TrackNothing {
		s.held.apply(ctx, event)
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	started := time.Now()
	if !yield(event) {
		return errLeft
	}
	if took := time.Since(started); took > s.pace.slowLoop {
		s.reportOnce("slow", fmt.Errorf("enum: your loop took %s for one event. Later events wait for it", took.Round(time.Second)))
	}
	s.done.add(event.ID)
	s.finished(ctx, event.ID)
	return nil
}

// resync hands over the servers after a gap. Moving on without that would leave
// the gap for good, so when they cannot be read it asks again.
func (s *Stream) resync(ctx context.Context, cursor string) error {
	switch {
	case s.opts.OnResync == nil:
		s.report(errors.New("enum: some events are lost, because this program was away for longer than they are kept"))
	case s.opts.Track != TrackNothing:
		s.opts.OnResync(s.Servers()) // read a moment ago, on connecting
	default:
		servers, err := s.client.Servers(ctx)
		refused, _ := errors.AsType[*Error](err)
		switch {
		case refused != nil && refused.Status == http.StatusForbidden:
			s.report(err) // this key never can
		case err != nil:
			return err
		default:
			s.opts.OnResync(only(s.opts.Servers, servers))
		}
	}
	s.finished(ctx, cursor)
	return nil
}

// read fills what we track.
func (s *Stream) read(ctx context.Context) error {
	if err := s.held.read(ctx); err != nil {
		return err
	}
	s.readAt = time.Now()
	if s.opts.OnServers != nil {
		s.opts.OnServers(s.Servers())
	}
	return nil
}

func (s *Stream) setCursor(cursor string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cursor = cursor
}

// finished moves the cursor. Saving is not cut short by ctx: the event was
// handled, and must not come again after a clean stop.
func (s *Stream) finished(ctx context.Context, cursor string) {
	if cursor == "" || cursor == s.Cursor() {
		return
	}
	s.setCursor(cursor)
	if s.opts.Cursor == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if err := s.opts.Cursor.Save(ctx, cursor); err != nil {
		s.report(fmt.Errorf("enum: could not save the cursor: %w", err))
	}
}

func (s *Stream) report(err error) {
	if s.opts.OnError != nil {
		s.opts.OnError(err)
		return
	}
	slog.Warn("enum: event stream", "err", err)
}

func (s *Stream) reportOnce(what string, err error) {
	if !s.told[what] {
		s.told[what] = true
		s.report(err)
	}
}

// recent is the last events we finished. Delivery is at least once.
type recent struct {
	ids  [1024]string
	next int
	set  map[string]bool
}

func (r *recent) has(id string) bool { return r.set[id] }

func (r *recent) add(id string) {
	if r.set == nil {
		r.set = map[string]bool{}
	}
	delete(r.set, r.ids[r.next])
	r.ids[r.next], r.set[id] = id, true
	r.next = (r.next + 1) % len(r.ids)
}

func only(ids []string, servers []Server) []Server {
	if ids == nil {
		return servers
	}
	return slices.DeleteFunc(servers, func(s Server) bool { return !slices.Contains(ids, s.ID) })
}
