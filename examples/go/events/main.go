// Says in a Discord channel when one of your game servers goes down, comes back
// or gets its first player. After a restart it carries on where it stopped.
package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

const cursorFile = "cursor.txt" // the last event we handled

var api = cmp.Or(os.Getenv("ENUM_URL"), "https://api.enum.gg")

type Event struct {
	ID     string
	Type   string
	Server struct {
		ID          string
		Label, Name *string
	}
	Data struct {
		Reason            string  // server.offline
		Previous, Current *string // map, mode, version and name changes
		Players           int     // server.first_player and server.players_changed
	}
}

type Message struct {
	Type    string // subscribed, event, resync_required or error
	Cursor  string
	Message string
	Event   Event
}

// Strangers write server names, so they must not format text or make links.
var markdown = strings.NewReplacer(`\`, `\\`, `*`, `\*`, `_`, `\_`, `~`, `\~`, "`", "\\`", `|`, `\|`,
	`<`, `\<`, `>`, `\>`, `[`, `\[`, `]`, `\]`, `(`, `\(`, `)`, `\)`, `#`, `\#`, `:`, `\:`)

func handle(event Event) {
	name := event.Server.ID
	if event.Server.Name != nil {
		name = *event.Server.Name
	}
	if event.Server.Label != nil {
		name = *event.Server.Label
	}
	name = markdown.Replace(name)
	switch {
	case event.Type == "server.offline" && event.Data.Reason != "sleeping":
		announce(name + " went offline")
	case event.Type == "server.online":
		announce(name + " is online")
	// Comes when somebody joins a server that was empty for 10 minutes.
	case event.Type == "server.first_player":
		announce("Someone is playing on " + name)
	}
}

// A slow answer must not hold up the events for long.
var discord = http.Client{Timeout: 10 * time.Second}

// announce posts to the channel webhook in DISCORD_WEBHOOK, or prints.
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

// errRefused means trying again will not help.
var errRefused = errors.New("refused")

func listen(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	conn, res, err := websocket.Dial(ctx, api+"/v1/stream", &websocket.DialOptions{
		HTTPHeader: http.Header{"Authorization": {"Bearer " + os.Getenv("ENUM_KEY")}},
	})
	if err != nil {
		if res != nil && (res.StatusCode == 401 || res.StatusCode == 403) {
			return fmt.Errorf("%w: check ENUM_KEY, and that the key can receive events", errRefused)
		}
		return err
	}
	defer conn.CloseNow()

	subscribe := map[string]any{"type": "subscribe"}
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
		case "error":
			return fmt.Errorf("%w: %s", errRefused, message.Message)
		case "subscribed":
			log.Println("Connected. Waiting for something to change.")
			err = save(message.Cursor)
		case "resync_required":
			log.Println("Away for over 7 days. Read /v1/servers to see how things are now.")
			err = save(message.Cursor)
		case "event":
			handle(message.Event)
			err = save(message.Event.ID)
		}
		if err != nil {
			return err
		}
	}
}

// keepAlive notices a connection that died without a word.
func keepAlive(ctx context.Context, conn *websocket.Conn) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(30 * time.Second):
		}
		ping, cancel := context.WithTimeout(ctx, 20*time.Second)
		err := conn.Ping(ping)
		cancel()
		if err != nil {
			conn.CloseNow()
			return
		}
	}
}

// save replaces the file in one step, so a crash never leaves half an id.
func save(cursor string) error {
	if err := os.WriteFile(cursorFile+".new", []byte(cursor), 0o600); err != nil {
		return err
	}
	return os.Rename(cursorFile+".new", cursorFile)
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	wait := time.Second
	for {
		started := time.Now()
		err := listen(ctx)
		if ctx.Err() != nil {
			return
		}
		if errors.Is(err, errRefused) {
			log.Fatal(err)
		}
		if time.Since(started) > time.Minute {
			wait = time.Second
		}
		log.Println("Disconnected, trying again:", err)
		least := wait / 2
		if websocket.CloseStatus(err) == websocket.StatusTryAgainLater {
			least = max(least, 10*time.Second) // Enum is busy
		}
		// Spread out, so everybody does not come back at once.
		time.Sleep(least + rand.N(wait/2))
		wait = min(wait*2, 30*time.Second)
	}
}
