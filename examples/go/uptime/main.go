// Shows how much of the time each of your servers was online.
package main

import (
	"cmp"
	"context"
	"fmt"
	"log"

	enum "github.com/enum-gg/sdk/go"
)

// A figure is nil until Enum has watched the server for that whole period. Say so,
// because 0% would be wrong.
func percent(number *float64) string {
	if number == nil {
		return "not known yet"
	}
	return fmt.Sprint(*number, "%")
}

func main() {
	ctx := context.Background()
	client, err := enum.NewClient(enum.Options{})
	if err != nil {
		log.Fatal(err)
	}
	servers, err := client.Servers(ctx)
	if err != nil {
		log.Fatal(err)
	}
	for _, server := range servers {
		// What goes wrong is an *enum.Error. Its Code is for your program, its Message
		// is for you.
		up, err := client.Uptime(ctx, server.ID)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("%s: 24 hours %s, 7 days %s, 30 days %s\n",
			cmp.Or(server.Label, server.Name, server.ID),
			percent(up.Percent24h), percent(up.Percent7d), percent(up.Percent30d))
	}
}
