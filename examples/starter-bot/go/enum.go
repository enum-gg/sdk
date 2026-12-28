// What Enum knows: every server as it is now, kept up to date by events.

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

const cursorFile = "data/cursor.txt" // the last event we handled

var (
	api    string // where Enum answers
	client = &http.Client{Timeout: 30 * time.Second}

	mu      sync.Mutex // guards servers, and what is in them
	servers []*Server
)

type Server struct {
	ID          string
	Label, Name *string
	URL         string // its page on enum.gg
	Join        struct {
		URL     *string // starts the game
		Address *string // what players type
	}
	Game                        *struct{ Name *string }
	Status                      string // online, offline, sleeping or unknown
	Players                     *struct{ Current, Max int }
	Password                    *bool // nil when the game does not say
	Map, Mode, Version          *string
	Country                     *string // two letters
	ChartURL                    string  // the players of the last day, as a picture
	ImageURL                    *string // the server's icon, or the cover of its game
	LastCheckedAt, LastOnlineAt *time.Time
}

type Event struct {
	ID, Type               string
	OccurredAt, RecordedAt time.Time
	Server                 Server // only its id, label and name
	Data                   struct {
		Reason  string  // server.offline
		Players int     // server.players_changed
		Current *string // map, mode, version and name changes
	}
}

type Message struct {
	Type    string // subscribed, event, resync_required or error
	Cursor  string
	Message string
	Event   Event
}

// errRefused means trying again will not help.
var errRefused = errors.New("refused")

// statusError is an answer from Enum that is not a 200.
type statusError int

func (code statusError) Error() string {
	return fmt.Sprintf("Enum answered %d", int(code))
}

func get(ctx context.Context, path string, into any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, api+path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+os.Getenv("ENUM_KEY"))
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	switch res.StatusCode {
	case http.StatusOK:
		return json.NewDecoder(res.Body).Decode(into)
	case http.StatusUnauthorized, http.StatusForbidden:
		return fmt.Errorf("%w: the key must be allowed to read servers", errRefused)
	}
	return statusError(res.StatusCode)
}

func readAll(ctx context.Context) error {
	var found []*Server
	for path := "/v1/servers"; path != ""; {
		var page struct {
			Servers    []*Server
			NextCursor *string
		}
		if err := get(ctx, path, &page); err != nil {
			return err
		}
		found = append(found, page.Servers...)
		path = ""
		if page.NextCursor != nil {
			path = "/v1/servers?cursor=" + url.QueryEscape(*page.NextCursor)
		}
	}
	mu.Lock()
	for i, server := range found {
		// An event can overtake the answer. Keep whichever is newer.
		held := find(server.ID)
		if held != nil && older(server.LastCheckedAt, held.LastCheckedAt) {
			found[i] = held
		}
	}
	servers = found
	mu.Unlock()
	updateAll()
	return nil
}

// readAgain looks now and then, because no event says that you added or removed a
// server.
func readAgain(ctx context.Context) {
	for range time.Tick(10 * time.Minute) {
		if err := readAll(ctx); err != nil {
			log.Println("Could not read the servers:", err)
		}
	}
}

// find needs mu.
func find(id string) *Server {
	for _, server := range servers {
		if server.ID == id {
			return server
		}
	}
	return nil
}

func older(a, b *time.Time) bool { return a != nil && b != nil && a.Before(*b) }

// apply changes what we hold the way an event says.
func apply(ctx context.Context, event Event) error {
	if !change(event) {
		if err := readOne(ctx, event); err != nil {
			return err
		}
	}
	for _, id := range event.Server.channelIDs() {
		boards[id].update()
	}
	return nil
}

// change is false when the event does not say enough.
func change(event Event) bool {
	mu.Lock()
	defer mu.Unlock()
	server, data := find(event.Server.ID), event.Data
	if server == nil {
		return false
	}
	if older(&event.RecordedAt, server.LastCheckedAt) {
		return true // we already read something newer
	}
	switch event.Type {
	case "server.online":
		return false
	case "server.offline":
		server.Status, server.Players = "offline", nil
		server.LastOnlineAt = &event.OccurredAt
		if data.Reason == "sleeping" {
			server.Status = "sleeping"
		}
	case "server.players_changed":
		if server.Players != nil {
			server.Players.Current = data.Players
		}
	case "server.map_changed":
		server.Map = data.Current
	case "server.mode_changed":
		server.Mode = data.Current
	case "server.version_changed":
		server.Version = data.Current
	case "server.renamed":
		server.Name = data.Current
	}
	server.LastCheckedAt = &event.RecordedAt
	return true
}

func readOne(ctx context.Context, event Event) error {
	var server *Server
	for range 3 {
		server = &Server{}
		err := get(ctx, "/v1/servers/"+event.Server.ID, server)
		if errors.Is(err, statusError(http.StatusNotFound)) {
			server = nil // you removed it
			break
		}
		if err != nil {
			return err
		}
		// The event can come a moment before the new state is saved, so look again
		// if the answer is too old.
		if !older(server.LastCheckedAt, &event.OccurredAt) {
			break
		}
		time.Sleep(time.Second)
	}
	mu.Lock()
	defer mu.Unlock()
	i := slices.Index(servers, find(event.Server.ID))
	switch {
	case i >= 0 && server != nil:
		servers[i] = server
	case i >= 0:
		servers = slices.Delete(servers, i, i+1)
	case server != nil:
		servers = append(servers, server)
	}
	return nil
}

func listen(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	conn, res, err := websocket.Dial(ctx, api+"/v1/stream", &websocket.DialOptions{
		HTTPHeader: http.Header{"Authorization": {"Bearer " + os.Getenv("ENUM_KEY")}},
	})
	if err != nil {
		if res == nil {
			return err
		}
		if res.StatusCode == 401 || res.StatusCode == 403 {
			return fmt.Errorf("%w: check ENUM_KEY, and that the key can receive events",
				errRefused)
		}
		return statusError(res.StatusCode)
	}
	defer conn.CloseNow()

	subscribe := map[string]string{"type": "subscribe"}
	if after, err := os.ReadFile(cursorFile); err == nil {
		subscribe["after"] = string(after)
	}
	if err := wsjson.Write(ctx, conn, subscribe); err != nil {
		return err
	}
	go keepAlive(ctx, conn)
	for {
		var message Message
		err := wsjson.Read(ctx, conn, &message)
		if websocket.CloseStatus(err) == 4001 {
			return fmt.Errorf("%w: the key was revoked or has expired", errRefused)
		}
		if err != nil {
			return err
		}
		cursor := message.Cursor
		switch message.Type {
		case "error":
			return fmt.Errorf("%w: %s", errRefused, message.Message)
		case "subscribed", "resync_required":
			if err := readAll(ctx); err != nil {
				return err
			}
			log.Println(watching())
		case "event":
			if err := apply(ctx, message.Event); err != nil {
				return err
			}
			alert(message.Event)
			cursor = message.Event.ID
		default:
			continue
		}
		if err := save(cursorFile, cursor); err != nil {
			return err
		}
	}
}

// keepAlive notices a connection that died without a word.
func keepAlive(ctx context.Context, conn *websocket.Conn) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(30 * time.Second):
		}
		ping, cancel := context.WithTimeout(ctx, 20*time.Second)
		err := conn.Ping(ping)
		cancel()
		if err != nil {
			conn.CloseNow()
			return
		}
	}
}

func stayConnected(ctx context.Context) error {
	wait := time.Second
	for {
		started := time.Now()
		err := listen(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if errors.Is(err, errRefused) {
			return err
		}
		if time.Since(started) > time.Minute {
			wait = time.Second
		}
		log.Println("Disconnected, trying again:", err)
		least := wait / 2
		switch {
		case websocket.CloseStatus(err) == websocket.StatusTryAgainLater:
			least = max(least, 10*time.Second) // Enum is busy
		case errors.Is(err, statusError(http.StatusTooManyRequests)):
			least = time.Minute
		}
		// Spread out, so everybody does not come back at once.
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(least + rand.N(wait/2)):
		}
		wait = min(wait*2, 30*time.Second)
	}
}

// save replaces the file in one step, so a crash never leaves half of it.
func save(file, text string) error {
	if err := os.WriteFile(file+".new", []byte(text), 0o600); err != nil {
		return err
	}
	return os.Rename(file+".new", file)
}
