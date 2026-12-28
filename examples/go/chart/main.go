// Puts a chart of the last day's players in a Discord channel, and keeps it up to
// date. Enum draws the picture and hosts it.
package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

var (
	api     = cmp.Or(os.Getenv("ENUM_URL"), "https://api.enum.gg")
	key     = "Bearer " + os.Getenv("ENUM_KEY")
	webhook = os.Getenv("DISCORD_WEBHOOK")
	client  = &http.Client{Timeout: 30 * time.Second}
)

type Server struct {
	ID          string
	Label, Name *string
	ChartURL    string
}

func (s Server) name() string { return *cmp.Or(s.Label, s.Name, &s.ID) }

// The address works without your key, so Discord can load it. Discord keeps a picture
// for as long as its address stays the same, so each new chart needs a new v. The id
// of an event is one.
func (s Server) chart(version string) string {
	options := url.Values{
		"size": {"medium"}, "background": {"dark"}, "color": {"57f287"}, "hours": {"24"}, "v": {version},
	}
	return s.ChartURL + "?" + options.Encode()
}

func call(method, url string, body, into any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequest(method, url, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if body == nil { // a call to Enum. Never send Discord your key.
		req.Header.Set("Authorization", key)
	}
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusTooManyRequests {
		// Too many messages at once. Discord says how long to wait.
		seconds, _ := strconv.ParseFloat(res.Header.Get("Retry-After"), 64)
		time.Sleep(time.Duration(max(seconds, 1) * float64(time.Second)))
		return call(method, url, body, into)
	}
	if res.StatusCode >= 300 {
		return fmt.Errorf("%s: %s", req.URL.Host, res.Status)
	}
	return json.NewDecoder(res.Body).Decode(into)
}

func embed(server Server, version string) any {
	image := map[string]string{"url": server.chart(version)}
	return map[string]any{
		"embeds":           []any{map[string]any{"title": server.name(), "image": image}},
		"allowed_mentions": map[string]any{"parse": []string{}},
	}
}

// A Posted is the message of one server.
type Posted struct {
	Server  Server
	Message string
	Changed time.Time
}

var posted = map[string]*Posted{}

func postAll() error {
	// One message for each server. Without a webhook you get the addresses, to open in
	// a browser. A project has at most 50 servers, so one page has them all.
	var page struct{ Servers []Server }
	if err := call("GET", api+"/v1/servers", nil, &page); err != nil {
		return err
	}
	now := fmt.Sprint(time.Now().Unix())
	for _, server := range page.Servers {
		if webhook == "" {
			fmt.Printf("%s: %s\n", server.name(), server.chart(now))
			continue
		}
		var message struct{ ID string }
		if err := call("POST", webhook+"?wait=true", embed(server, now), &message); err != nil {
			return err
		}
		posted[server.ID] = &Posted{Server: server, Message: message.ID}
		fmt.Println("Posted the chart of", server.name())
	}
	return nil
}

type Event struct {
	ID     string
	Server struct{ ID string }
	Data   struct{ Players int }
}

func update(event Event) error {
	// Editing the message is enough for Discord to load the new picture. Once a minute
	// is plenty for a chart, and keeps you far from Discord's limits.
	last, ok := posted[event.Server.ID]
	if !ok || time.Since(last.Changed) < time.Minute {
		return nil
	}
	last.Changed = time.Now()
	var message struct{ ID string }
	if err := call("PATCH", webhook+"/messages/"+last.Message, embed(last.Server, event.ID), &message); err != nil {
		return err
	}
	fmt.Printf("%d players now, new chart for %s\n", event.Data.Players, last.Server.name())
	return nil
}

func main() {
	ctx := context.Background()
	conn, _, err := websocket.Dial(ctx, api+"/v1/stream", &websocket.DialOptions{
		HTTPHeader: http.Header{"Authorization": {key}},
	})
	if err != nil {
		log.Fatal(err)
	}
	subscribe := map[string]any{"type": "subscribe", "events": []string{"server.players_changed"}}
	if err := wsjson.Write(ctx, conn, subscribe); err != nil {
		log.Fatal(err)
	}

	// This ends when the connection drops. "Catch up after a restart" shows how to
	// connect again, and how to notice one that died without a word.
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
			err = postAll()
		case "event":
			err = update(message.Event)
		case "error":
			log.Fatal(message.Message)
		}
		if err != nil {
			log.Fatal(err)
		}
		if webhook == "" {
			return
		}
	}
}
