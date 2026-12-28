// A live scoreboard, for every server that sends scores. The server says whether it
// does, so there is no list of games here.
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
	ID           string
	Label, Name  *string
	Capabilities []string
}

// A score is what the game calls it: kills in one, points in another. nil means it
// did not say, which is not 0.
type Player struct {
	Name  string
	Score *int
	Bot   *bool
}

func (s Server) name() string { return *cmp.Or(s.Label, s.Name, &s.ID) }

// Capabilities is what this server can give, also while it is off or empty.
func (s Server) hasScores() bool { return slices.Contains(s.Capabilities, "player_score") }

type Event struct {
	Server Server
	Data   struct {
		Rows []Player // nil when there are too many players for one message
	}
}

var (
	servers = map[string]Server{}    // your servers, by id
	readAt  = map[string]time.Time{} // when a list that was too long was last read
)

func (p Player) score() int {
	if p.Score == nil {
		return 0
	}
	return *p.Score
}

// The five best, without bots. Players choose their names: before you put one in a
// Discord message, escape it and turn mentions off.
func show(server Server, players []Player) string {
	players = slices.DeleteFunc(players, func(p Player) bool { return p.Bot != nil && *p.Bot })
	slices.SortStableFunc(players, func(a, b Player) int { return b.score() - a.score() })
	var rows []string
	for _, player := range players[:min(5, len(players))] {
		if player.Score != nil {
			player.Name += fmt.Sprint(" ", *player.Score)
		}
		rows = append(rows, player.Name)
	}
	return server.name() + ": " + strings.Join(rows, ", ")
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

func read(id string) ([]Player, error) {
	var list struct{ Players []Player }
	err := get("/v1/servers/"+id+"/players", &list)
	return list.Players, err
}

func readAll() error {
	// Once, after connecting. A project has at most 50 servers, so one page has them all.
	var page struct{ Servers []Server }
	if err := get("/v1/servers", &page); err != nil {
		return err
	}
	for _, server := range page.Servers {
		servers[server.ID] = server
		if !server.hasScores() {
			fmt.Println(server.name() + ": sends no scores")
			continue
		}
		players, err := read(server.ID)
		if err != nil {
			return err
		}
		fmt.Println(show(server, players))
	}
	return nil
}

func scored(event Event) error {
	id, rows := event.Server.ID, event.Data.Rows
	server, known := servers[id]
	if !known { // added since
		if err := get("/v1/servers/"+id, &server); err != nil {
			return err
		}
		servers[id] = server
	}
	if !server.hasScores() {
		return nil // a ping or a team changed
	}
	if rows == nil {
		// Too many players for one message. Read the list, at most once a minute.
		if time.Since(readAt[id]) < time.Minute {
			return nil
		}
		readAt[id] = time.Now()
		var err error
		if rows, err = read(id); err != nil {
			return err
		}
	}
	fmt.Println(show(server, rows)) // here a bot edits its message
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
	// Scores come only when you ask for them by name.
	err = wsjson.Write(ctx, conn, map[string]any{"type": "subscribe", "events": []string{"server.scoreboard_changed"}})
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
			err = scored(message.Event)
		case "error":
			log.Fatal(message.Message)
		}
		if err != nil {
			log.Fatal(err)
		}
	}
}
