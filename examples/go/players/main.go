// Always knows who is on your servers. It reads the names once, and events say who
// joined and who left.
package main

import (
	"cmp"
	"context"
	"fmt"
	"log"
	"strings"

	enum "github.com/enum-gg/sdk/go"
)

// Not every game sends names, and an owner can have them hidden. Then State says so
// and there is only a count. Players choose their names: before you put one in a
// Discord message, escape it and turn mentions off.
func show(name string, list enum.PlayerList) string {
	if list.State != enum.ListKnown {
		count := 0
		if list.Count != nil {
			count = *list.Count
		}
		return fmt.Sprintf("%s: %d players", name, count)
	}
	var names []string
	for _, player := range list.Players {
		names = append(names, player.Name)
	}
	return name + ": " + strings.Join(names, ", ")
}

// There are no names when we do not know them, or when more than 20 moved at once.
func who(names []string, count int) string {
	return cmp.Or(strings.Join(names, ", "), fmt.Sprintf("%d players", count))
}

func main() {
	client, err := enum.NewClient(enum.Options{})
	if err != nil {
		log.Fatal(err)
	}

	// The SDK reads who is on when it connects. After that the events change it, and
	// stream.Players is always who is on now.
	var stream *enum.Stream
	stream = client.Stream(enum.StreamOptions{
		Track: enum.TrackPlayers,
		OnConnect: func() {
			for _, server := range stream.Servers() {
				name := cmp.Or(server.Label, server.Name, server.ID)
				fmt.Println(show(name, stream.Players(server.ID)))
			}
		},
	})

	for event, err := range stream.Events(context.Background()) {
		if err != nil {
			log.Fatal(err)
		}
		server := event.Server
		now := show(cmp.Or(server.Label, server.Name, server.ID), stream.Players(server.ID))
		switch data := event.Data.(type) {
		case enum.PlayersJoined:
			fmt.Printf("%s joined. %s\n", who(data.Names, data.Count), now)
		case enum.PlayersLeft:
			fmt.Printf("%s left. %s\n", who(data.Names, data.Count), now)
		}
	}
}
