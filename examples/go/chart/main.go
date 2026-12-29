// Puts a chart of the last day's players in a Discord channel, and keeps it up to
// date. Enum draws the picture and hosts it.
package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"strconv"
	"time"

	enum "github.com/enum-gg/sdk/go"
)

var (
	webhook = os.Getenv("DISCORD_WEBHOOK")
	discord = http.Client{Timeout: 30 * time.Second}
)

func nameOf(server enum.Server) string { return cmp.Or(server.Label, server.Name, server.ID) }

// The address works without your key, so Discord can load it. Discord keeps a picture
// for as long as its address stays the same, so each new chart needs a new version.
// The id of an event is one. Without any it is the current minute.
func chart(server enum.Server, version string) string {
	return server.Chart(enum.ChartOptions{
		Size: "medium", Background: "dark", Color: "57f287", Hours: 24, Version: version,
	})
}

// Sends the chart of a server, and returns the id of the message.
func send(method, url string, server enum.Server, version string) (string, error) {
	image := map[string]string{"url": chart(server, version)}
	body, _ := json.Marshal(map[string]any{
		"embeds":           []any{map[string]any{"title": nameOf(server), "image": image}},
		"allowed_mentions": map[string]any{"parse": []string{}},
	})
	req, err := http.NewRequest(method, url, bytes.NewReader(body))
	if err != nil {
		return "", errors.New("DISCORD_WEBHOOK is not a web address")
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := discord.Do(req)
	if err != nil {
		return "", errors.Unwrap(err) // the whole error has the address in it, a secret
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusTooManyRequests {
		// Too many messages at once. Discord says how long to wait.
		seconds, _ := strconv.ParseFloat(res.Header.Get("Retry-After"), 64)
		time.Sleep(time.Duration(cmp.Or(seconds, 1) * float64(time.Second)))
		return send(method, url, server, version)
	}
	if res.StatusCode >= 300 {
		return "", fmt.Errorf("Discord refused the message: %s", res.Status)
	}
	var message struct{ ID string }
	err = json.NewDecoder(res.Body).Decode(&message)
	return message.ID, err
}

var (
	messages = map[string]string{}    // the message of each server, by server id
	changed  = map[string]time.Time{} // when it last got a new chart
)

// One message for each server. The SDK hands over the list when it connects, and every
// 10 minutes for servers you added.
func post(servers []enum.Server) {
	for _, server := range servers {
		if messages[server.ID] != "" {
			continue
		}
		id, err := send("POST", webhook+"?wait=true", server, "")
		if err != nil {
			log.Println(err) // it is tried again with the next list
			continue
		}
		messages[server.ID] = id
		fmt.Println("Posted the chart of", nameOf(server))
	}
}

// Editing the message is enough for Discord to load the new picture. Once a minute is
// plenty for a chart, and keeps you far from Discord's limits.
func update(server enum.Server, version string, players int) {
	id := messages[server.ID]
	if id == "" || time.Since(changed[server.ID]) < time.Minute {
		return
	}
	changed[server.ID] = time.Now()
	if _, err := send("PATCH", webhook+"/messages/"+id, server, version); err != nil {
		log.Println(err)
		return
	}
	fmt.Printf("%d players now, new chart for %s\n", players, nameOf(server))
}

func main() {
	ctx := context.Background()
	client, err := enum.NewClient(enum.Options{})
	if err != nil {
		log.Fatal(err)
	}
	// Without a webhook you get the addresses, to open in a browser.
	if webhook == "" {
		servers, err := client.Servers(ctx)
		if err != nil {
			log.Fatal(err)
		}
		for _, server := range servers {
			fmt.Printf("%s: %s\n", nameOf(server), chart(server, ""))
		}
		return
	}

	// With Track, a server you get from the stream is always up to date.
	stream := client.Stream(enum.StreamOptions{Track: enum.TrackServers, OnServers: post})
	for event, err := range stream.Events(ctx) {
		if err != nil {
			log.Fatal(err)
		}
		server, ok := stream.Server(event.Server.ID)
		if data, moved := event.Data.(enum.PlayersChanged); ok && moved {
			update(server, event.ID, data.Players)
		}
	}
}
