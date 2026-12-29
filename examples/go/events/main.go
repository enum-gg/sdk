// Says in a Discord channel when one of your game servers goes down, comes back
// or gets its first player. After a restart it carries on where it stopped.
package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"time"

	enum "github.com/enum-gg/sdk/go"
)

// Strangers write server names, so they must not format text or make links.
var markdown = strings.NewReplacer(`\`, `\\`, `*`, `\*`, `_`, `\_`, `~`, `\~`, "`", "\\`", `|`, `\|`,
	`<`, `\<`, `>`, `\>`, `[`, `\[`, `]`, `\]`, `(`, `\(`, `)`, `\)`, `#`, `\#`, `:`, `\:`)

func handle(event enum.Event) {
	name := markdown.Replace(cmp.Or(event.Server.Label, event.Server.Name, event.Server.ID))
	switch data := event.Data.(type) {
	case enum.Offline:
		// A free host putting an empty server to sleep is not an outage.
		if data.Reason != enum.ReasonSleeping {
			announce(name + " went offline")
		}
	case enum.Online:
		announce(name + " is online")
	case enum.FirstPlayer: // somebody joined a server that was empty for 10 minutes
		announce("Someone is playing on " + name)
	}
}

// A slow answer must not hold up the events for long.
var discord = http.Client{Timeout: 10 * time.Second}

// Posts to the channel webhook in DISCORD_WEBHOOK, or prints.
func announce(text string) {
	log.Println(text)
	url := os.Getenv("DISCORD_WEBHOOK")
	if url == "" {
		return
	}
	// Nothing in a name may ping anybody either.
	body, _ := json.Marshal(map[string]any{"content": text, "allowed_mentions": map[string]any{"parse": []string{}}})
	for range 3 {
		res, err := discord.Post(url, "application/json", bytes.NewReader(body))
		if err != nil {
			// The whole error has the address in it, which is a secret.
			log.Println("Discord did not answer:", errors.Unwrap(err))
			return
		}
		res.Body.Close()
		if res.StatusCode < 300 {
			return
		}
		log.Println("Discord refused the message:", res.Status)
		if res.StatusCode != http.StatusTooManyRequests {
			return
		}
		// Too many messages at once. Discord says how long to wait.
		seconds, _ := strconv.ParseFloat(res.Header.Get("Retry-After"), 64)
		time.Sleep(time.Duration(min(seconds, 30) * float64(time.Second)))
	}
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	client, err := enum.NewClient(enum.Options{})
	if err != nil {
		log.Fatal(err)
	}
	stream := client.Stream(enum.StreamOptions{
		Cursor:    enum.FileCursor("cursor.txt"), // the last event we handled
		OnConnect: func() { log.Println("Connected. Waiting for something to change.") },
	})
	for event, err := range stream.Events(ctx) {
		// A dropped connection comes back on its own. A revoked key does not.
		if err != nil {
			log.Fatal(err)
		}
		handle(event)
	}
}
