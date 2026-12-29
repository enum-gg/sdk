// Lists your servers, with their status and players.
package main

import (
	"cmp"
	"context"
	"fmt"
	"log"
	"os"

	enum "github.com/enum-gg/sdk/go"
)

func main() {
	ctx := context.Background()
	client, err := enum.NewClient(enum.Options{})
	if err != nil {
		log.Fatal(err)
	}

	// With an address it adds that server first:
	//   go run . your.server.address:27015
	if len(os.Args) > 1 {
		added, err := client.AddServer(ctx, os.Args[1], "")
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println("Added", added.ID)
	}

	servers, err := client.Servers(ctx)
	if err != nil {
		log.Fatal(err)
	}
	for _, server := range servers {
		fmt.Printf("%s: %s", cmp.Or(server.Label, server.Name, server.ID), server.Status)
		// Players is nil unless the server is online.
		if players := server.Players; players != nil {
			fmt.Printf(", %d of %d players", players.Current, players.Max)
		}
		fmt.Println()
	}
}
