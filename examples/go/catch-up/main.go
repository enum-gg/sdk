// Gets the events it missed while it was off, up to 7 days back. Stop it, let
// something happen, and start it again.
package main

import (
	"cmp"
	"context"
	"fmt"
	"log"

	enum "github.com/enum-gg/sdk/go"
)

func main() {
	client, err := enum.NewClient(enum.Options{})
	if err != nil {
		log.Fatal(err)
	}
	stream := client.Stream(enum.StreamOptions{
		// The cursor is the id of the last event you handled. Here it lives in a file,
		// so a restart carries on from it.
		Cursor:       enum.FileCursor("cursor.txt"),
		OnConnect:    func() { fmt.Println("Connected.") },
		OnDisconnect: func(error) { fmt.Println("Disconnected, trying again.") },
		// Away for more than 7 days: the events are gone, so you get every server as it
		// is now.
		OnResync: func(servers []enum.Server) {
			fmt.Printf("Away too long. You have %d servers.\n", len(servers))
		},
		// Every try that failed. Leave this out and they go to the log.
		OnError: func(error) {},
	})

	// Missed events come first, in order, and then live ones. Player counts are the
	// exception: an old count is of no use, so they are never sent late.
	for event, err := range stream.Events(context.Background()) {
		// A dropped connection comes back. A revoked key does not.
		if err != nil {
			log.Fatal(err)
		}
		// The cursor is saved when the loop asks for the next event. If your program
		// crashes halfway, you get the same event again instead of losing it.
		server := event.Server
		fmt.Printf("%s: %s\n", event.Type, cmp.Or(server.Label, server.Name, server.ID))
	}
}
