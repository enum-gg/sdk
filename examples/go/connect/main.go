// Prints a line every time something happens on one of your game servers.
package main

import (
	"cmp"
	"context"
	"fmt"
	"log"

	enum "github.com/enum-gg/sdk/go"
)

func main() {
	// Reads your API key from ENUM_KEY. A key belongs to one project, so there is no
	// project id to fill in.
	client, err := enum.NewClient(enum.Options{})
	if err != nil {
		log.Fatal(err)
	}
	stream := client.Stream(enum.StreamOptions{
		OnConnect: func() { fmt.Println("Connected. Waiting for something to change.") },
	})

	// Enum sends each event as it happens. If the connection drops, the SDK connects
	// again by itself. You get an error only when that is of no use, such as for a
	// wrong key.
	for event, err := range stream.Events(context.Background()) {
		if err != nil {
			log.Fatal(err)
		}
		// Label is the name you gave the server. It is empty until you do.
		server := event.Server
		fmt.Printf("%s: %s\n", event.Type, cmp.Or(server.Label, server.Name, server.ID))
	}
}
