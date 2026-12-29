// Always knows how your servers are, without asking again and again. Use it under a
// status message, a website or a bot command.
package main

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

var (
	api    = cmp.Or(os.Getenv("ENUM_URL"), "https://api.enum.gg")
	key    = "Bearer " + os.Getenv("ENUM_KEY")
	client = &http.Client{Timeout: 30 * time.Second}
)

type Server struct {
	ID            string
	Label, Name   *string
	Status        string                      // online, offline, sleeping or unknown
	Players       *struct{ Current, Max int } // nil unless it is online
	Map           *string
	LastCheckedAt *time.Time
}

type Event struct {
	Type       string
	RecordedAt time.Time
	Server     struct{ ID string }
	Data       struct {
		Players int     // server.players_changed
		Current *string // server.map_changed
		Reason  string  // server.offline
	}
}

// Every server as it is now, by id. This is what the rest of your program reads. If
// other goroutines read it too, put a sync.RWMutex around it.
var servers = map[string]*Server{}

func show(server *Server) {
	count := server.Status
	if p := server.Players; p != nil {
		count = fmt.Sprintf("%d of %d players", p.Current, p.Max)
	}
	noMap := "no map"
	name := *cmp.Or(server.Label, server.Name, &server.ID)
	fmt.Printf("%s: %s, %s\n", name, count, *cmp.Or(server.Map, &noMap))
}

func get(path string, into any) error {
	req, err := http.NewRequest("GET", api+path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", key)
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: %s", path, res.Status)
	}
	return json.NewDecoder(res.Body).Decode(into)
}

func readAll() error {
	// Read them once, after connecting. Reading first would miss a change that
	// happens in between.
	path := "/v1/servers"
	for {
		var page struct {
			Servers    []*Server
			NextCursor *string
		}
		if err := get(path, &page); err != nil {
			return err
		}
		for _, server := range page.Servers {
			servers[server.ID] = server
			show(server)
		}
		if page.NextCursor == nil {
			return nil
		}
		path = "/v1/servers?cursor=" + url.QueryEscape(*page.NextCursor)
	}
}

func apply(event Event) error {
	id, data := event.Server.ID, event.Data
	server, known := servers[id]
	// An event can be older than what you just read. Then you already have it.
	if known && server.LastCheckedAt != nil {
		if event.RecordedAt.Before(*server.LastCheckedAt) {
			return nil
		}
	}
	switch {
	case known && event.Type == "server.players_changed" && server.Players != nil:
		server.Players.Current = data.Players
	case known && event.Type == "server.map_changed":
		server.Map = data.Current
	case known && event.Type == "server.offline":
		server.Status, server.Players = "offline", nil
		if data.Reason == "sleeping" {
			server.Status = "sleeping"
		}
	case known && event.Type == "server.first_player":
		// Nothing to change: the count comes with server.players_changed.
	default:
		// Back online, renamed, or new to you: read that one server again.
		time.Sleep(2 * time.Second) // it is there a moment after the event
		server = &Server{}
		if err := get("/v1/servers/"+id, server); err != nil {
			return err
		}
		servers[id] = server
	}
	show(server)
	return nil
}

// A connection can die without a word. A ping that gets no answer ends it.
func keepAlive(ctx context.Context, conn *websocket.Conn) {
	for {
		time.Sleep(30 * time.Second)
		ping, cancel := context.WithTimeout(ctx, 20*time.Second)
		err := conn.Ping(ping)
		cancel()
		if err != nil {
			conn.CloseNow()
			return
		}
	}
}

func main() {
	ctx := context.Background()
	conn, _, err := websocket.Dial(ctx, api+"/v1/stream", &websocket.DialOptions{
		HTTPHeader: http.Header{"Authorization": {key}},
	})
	if err != nil {
		log.Fatal(err)
	}
	err = wsjson.Write(ctx, conn, map[string]string{"type": "subscribe"})
	if err != nil {
		log.Fatal(err)
	}
	go keepAlive(ctx, conn)

	// This ends when the connection drops. "Catch up after a restart" shows how to
	// connect again: read every server again when you do.
	for {
		var message struct {
			Type, Message string
			Event         Event
		}
		if err := wsjson.Read(ctx, conn, &message); err != nil {
			log.Fatal(err)
		}
		switch message.Type {
		case "subscribed":
			err = readAll()
		case "event":
			err = apply(message.Event)
		case "error":
			log.Fatal(message.Message)
		}
		if err != nil {
			log.Fatal(err)
		}
	}
}
