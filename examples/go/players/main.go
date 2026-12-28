// Always knows who is on your servers. It reads the names once, and events say who
// joined and who left.
package main

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"slices"
	"strings"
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
	ID          string
	Label, Name *string
}

type Player struct {
	Name string
	Bot  *bool // nil when the game does not say
}

type List struct {
	State   string // known, empty, count_only, hidden, offline or unknown
	Count   *int
	Players []Player
	AsOf    *time.Time
}

type Event struct {
	Type       string
	OccurredAt time.Time
	Server     Server
	Data       struct {
		Names          []string // nil when we do not know them, or when more than 20 moved
		Count, Players int
	}
}

// Who is on each server now, by server id. The rest of your program reads this. If
// other goroutines read it too, put a sync.RWMutex around it.
var lists = map[string]*List{}

// Not every game sends names, and an owner can have them hidden. Then State says so
// and there is only a count. Players choose their names: before you put one in a
// Discord message, escape it and turn mentions off.
func show(server Server) string {
	list, name := lists[server.ID], *cmp.Or(server.Label, server.Name, &server.ID)
	if list.State == "known" {
		var names []string
		for _, player := range list.Players {
			names = append(names, player.Name)
		}
		return name + ": " + strings.Join(names, ", ")
	}
	var none int
	return fmt.Sprintf("%s: %d players", name, *cmp.Or(list.Count, &none))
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

func read(id string) error {
	list := &List{}
	lists[id] = list
	err := get("/v1/servers/"+id+"/players", list)
	// Bots are in the list too, and no event says when one comes or goes.
	list.Players = slices.DeleteFunc(list.Players, func(p Player) bool { return p.Bot != nil && *p.Bot })
	return err
}

func readAll() error {
	// Once, after connecting. Reading first would miss who joins in between. A
	// project has at most 50 servers, so one page has them all.
	var page struct{ Servers []Server }
	if err := get("/v1/servers", &page); err != nil {
		return err
	}
	for _, server := range page.Servers {
		if err := read(server.ID); err != nil {
			return err
		}
		fmt.Println(show(server))
	}
	return nil
}

func apply(event Event) error {
	id, data := event.Server.ID, event.Data
	switch event.Type {
	case "server.offline":
		lists[id] = &List{State: "offline"}
		return nil
	case "server.online":
		time.Sleep(2 * time.Second) // the list is there a moment after the event
		return read(id)
	}
	list := cmp.Or(lists[id], &List{})
	// An event can be older than the list you just read. Then it is in there already.
	if list.AsOf != nil && !event.OccurredAt.After(*list.AsOf) {
		return nil
	}
	did := "left"
	if event.Type == "server.players_joined" {
		did = "joined"
	}
	if data.Names != nil && (list.State == "known" || list.State == "empty") {
		for _, name := range data.Names {
			if did == "joined" {
				list.Players = append(list.Players, Player{Name: name})
			} else if i := slices.IndexFunc(list.Players, func(p Player) bool { return p.Name == name }); i >= 0 {
				list.Players = slices.Delete(list.Players, i, i+1)
			}
		}
		list.State, list.Count = "known", &data.Players
		if data.Players == 0 {
			list.State = "empty"
		}
	} else if err := read(id); err != nil {
		// No names is the one time to read the list again.
		return err
	}
	who := cmp.Or(strings.Join(data.Names, ", "), fmt.Sprintf("%d players", data.Count))
	fmt.Printf("%s %s. %s\n", who, did, show(event.Server))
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
	// Joins and leaves come only when you ask for them by name.
	err = wsjson.Write(ctx, conn, map[string]any{
		"type":   "subscribe",
		"events": []string{"server.players_joined", "server.players_left", "server.online", "server.offline"},
	})
	if err != nil {
		log.Fatal(err)
	}
	go keepAlive(ctx, conn)

	// This ends when the connection drops. "Catch up after a restart" shows how to
	// connect again: read every list again when you do.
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
