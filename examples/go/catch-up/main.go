// Gets the events it missed while it was off, up to 7 days back. Stop it, let
// something happen, and start it again.
package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

var api = cmp.Or(os.Getenv("ENUM_URL"), "https://api.enum.gg")

// The cursor is the id of the last event you handled. Here it lives in a file, so a
// restart carries on from it.
const cursorFile = "cursor.txt"

func save(cursor string) {
	// Replace the file in one step, so a crash never leaves half an id in it.
	err := os.WriteFile(cursorFile+".new", []byte(cursor), 0o600)
	if err == nil {
		err = os.Rename(cursorFile+".new", cursorFile)
	}
	if err != nil {
		log.Fatal(err)
	}
}

type Event struct {
	ID, Type string
	Server   struct{ ID, Label, Name *string }
}

type Message struct {
	Type    string // subscribed, event, resync_required or error
	Cursor  string
	Message string
	Event   Event
}

func handle(event Event) {
	server := event.Server
	fmt.Printf("%s: %s\n", event.Type, *cmp.Or(server.Label, server.Name, server.ID))
}

var errRefused = errors.New("refused")

func listen(ctx context.Context) error {
	conn, res, err := websocket.Dial(ctx, api+"/v1/stream", &websocket.DialOptions{
		HTTPHeader: http.Header{"Authorization": {"Bearer " + os.Getenv("ENUM_KEY")}},
	})
	if err != nil {
		if res != nil && (res.StatusCode == 401 || res.StatusCode == 403) {
			return fmt.Errorf("%w: check ENUM_KEY, and that the key can receive events",
				errRefused)
		}
		return err
	}
	defer conn.CloseNow()

	// Missed events come first, in order, and then live ones. Player counts are the
	// exception: an old count is of no use, so they are never late.
	subscribe := map[string]string{"type": "subscribe"}
	if after, err := os.ReadFile(cursorFile); err == nil {
		subscribe["after"] = string(after)
	}
	if err := wsjson.Write(ctx, conn, subscribe); err != nil {
		return err
	}
	go keepAlive(ctx, conn)

	for {
		var message Message
		err := wsjson.Read(ctx, conn, &message)
		if websocket.CloseStatus(err) == 4001 {
			return fmt.Errorf("%w: the key was revoked or has expired", errRefused)
		}
		if err != nil {
			return err
		}
		switch message.Type {
		case "subscribed":
			fmt.Println("Connected.")
			save(message.Cursor)
		case "event":
			// Save after the work, not before. If your program crashes halfway, you
			// get the same event again instead of losing it.
			handle(message.Event)
			save(message.Event.ID)
		case "resync_required":
			// Away for more than 7 days, so the events are gone. Read /v1/servers to
			// see how things are now.
			fmt.Println("Away too long. Starting again from now.")
			save(message.Cursor)
		case "error":
			return fmt.Errorf("%w: %s", errRefused, message.Message)
		}
	}
}

// A connection can die without a word. A ping that gets no answer ends it.
func keepAlive(ctx context.Context, conn *websocket.Conn) {
	for {
		time.Sleep(30 * time.Second)
		ping, cancel := context.WithTimeout(ctx, 20*time.Second)
		err := conn.Ping(ping)
		cancel()
		if err != nil {
			conn.CloseNow()
			return
		}
	}
}

func main() {
	wait := time.Second
	for {
		started := time.Now()
		err := listen(context.Background())
		// A wrong key stays wrong, so stop. Anything else may pass.
		if errors.Is(err, errRefused) {
			log.Fatal(err)
		}
		fmt.Println("Disconnected, trying again.")
		if time.Since(started) > time.Minute {
			wait = time.Second
		}
		// Wait longer each time, and not exactly as long as everybody else.
		time.Sleep(wait/2 + rand.N(wait/2))
		wait = min(wait*2, 30*time.Second)
	}
}
