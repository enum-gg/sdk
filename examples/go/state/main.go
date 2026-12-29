// Always knows how your servers are, without asking again and again. Use it under a
// status message, a website or a bot command.
package main

import (
	"cmp"
	"context"
	"fmt"
	"log"

	enum "github.com/enum-gg/sdk/go"
)

func show(server enum.Server) {
	name := cmp.Or(server.Label, server.Name, server.ID)
	now := string(server.Status)
	if players := server.Players; players != nil { // nil unless it is online
		now = fmt.Sprintf("%d of %d players", players.Current, players.Max)
	}
	fmt.Printf("%s: %s, %s\n", name, now, cmp.Or(server.Map, "no map"))
}

func main() {
	client, err := enum.NewClient(enum.Options{})
	if err != nil {
		log.Fatal(err)
	}

	known := 0
	stream := client.Stream(enum.StreamOptions{
		// The SDK reads your servers once when it connects. After that the events change
		// them. stream.Servers() is always how things are now, from any goroutine.
		Track: enum.TrackServers,
		// Called for that first read, and for one more every 10 minutes to notice
		// servers you added or removed.
		OnServers: func(servers []enum.Server) {
			if len(servers) == known {
				return
			}
			known = len(servers)
			for _, server := range servers {
				show(server)
			}
		},
	})

	for event, err := range stream.Events(context.Background()) {
		if err != nil {
			log.Fatal(err)
		}
		// By the time you get an event, the server has the change in it.
		if server, ok := stream.Server(event.Server.ID); ok {
			show(server)
		}
	}
}
