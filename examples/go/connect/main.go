// Prints a line every time something happens on one of your game servers.
package main

import (
	"cmp"
	"context"
	"fmt"
	"log"
	"net/http"
	"os"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

var api = cmp.Or(os.Getenv("ENUM_URL"), "https://api.enum.gg")

type Message struct {
	Type    string // subscribed, event or error
	Message string // what is wrong, in an error
	Event   struct {
		Type   string
		Server struct{ ID, Label, Name *string }
	}
}

func main() {
	ctx := context.Background()

	// A key belongs to one project, so there is no project id to fill in.
	conn, _, err := websocket.Dial(ctx, api+"/v1/stream", &websocket.DialOptions{
		HTTPHeader: http.Header{"Authorization": {"Bearer " + os.Getenv("ENUM_KEY")}},
	})
	if err != nil {
		log.Fatal("Could not connect. Check ENUM_KEY. ", err)
	}

	// Nothing arrives before you subscribe. This asks for every event of every
	// server in the project.
	err = wsjson.Write(ctx, conn, map[string]string{"type": "subscribe"})
	if err != nil {
		log.Fatal(err)
	}

	// From here on Enum sends a message whenever something changes. This ends when
	// the connection drops: "Catch up after a restart" stays on.
	for {
		var message Message
		if err := wsjson.Read(ctx, conn, &message); err != nil {
			log.Fatal(err)
		}
		switch message.Type {
		case "subscribed":
			fmt.Println("Connected. Waiting for something to change.")
		case "event":
			// Label is the name you gave the server. It is nil until you do.
			server := message.Event.Server
			name := *cmp.Or(server.Label, server.Name, server.ID)
			fmt.Printf("%s: %s\n", message.Event.Type, name)
		case "error":
			log.Fatal(message.Message)
		}
	}
}
