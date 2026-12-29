# Enum for Go

Live game server events and status for your own Discord bot, dashboard or script.
Enum checks your servers about every 30 seconds and tells your code when one goes
offline, comes back, changes map or gets a player.

Works with Steam games such as Rust, Counter-Strike 2, Garry's Mod, ARK and Valheim,
and with FiveM, RedM, Minecraft Java and Bedrock, Palworld, SCUM, Assetto Corsa and
more. The API is free.

Needs Go 1.26 or newer. It has one dependency, for the WebSocket.

<!-- after the first release -->
```sh
go get github.com/enum-gg/sdk/go
```

Create a project and a key at [enum.gg/console/developers](https://enum.gg/console/developers).

Save this as `main.go` and run it with `ENUM_KEY=... go run .`:

```go
package main

import (
	"cmp"
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"

	enum "github.com/enum-gg/sdk/go"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	client, err := enum.NewClient(enum.Options{})
	if err != nil {
		log.Fatal(err)
	}
	stream := client.Stream(enum.StreamOptions{Cursor: enum.FileCursor("cursor.txt")})
	for event, err := range stream.Events(ctx) {
		if err != nil {
			log.Fatal(err)
		}
		name := cmp.Or(event.Server.Label, event.Server.Name, event.Server.ID)
		switch data := event.Data.(type) {
		case enum.Offline:
			if data.Reason != enum.ReasonSleeping { // its host stopped it, not an outage
				fmt.Println(name, "went offline")
			}
		case enum.MapChanged:
			fmt.Println(name, "is now on", data.Current)
		}
	}
}
```

The loop runs until you cancel `ctx`. It gets an `err` only when going on is of no use,
such as a key that was refused.

| `event.Data` | When | Fields |
|---|---|---|
| `Online` | It answers again | |
| `Offline` | No answer for at least 3 minutes, or its host stopped it | `Reason` |
| `MapChanged` | The map changed | `Previous`, `Current` |
| `ModeChanged` | The game mode changed | `Previous`, `Current` |
| `VersionChanged` | The server was updated | `Previous`, `Current` |
| `Renamed` | The server changed its name | `Previous`, `Current` |
| `FirstPlayer` | Somebody joined after nobody had been on for 10 minutes | `Players`, `EmptySince` |
| `PlayersChanged` | The number of players changed | `PreviousPlayers`, `Players` |
| `PlayersJoined` | Somebody joined | `Names`, `Count`, `Players` |
| `PlayersLeft` | Somebody left | `Names`, `Count`, `Players` |
| `ScoreboardChanged` | A score, ping or team changed | `Rows`, `Players` |
| `Unknown` | Something newer than this package | `JSON` |

`PlayersChanged` and the three after it are live only: they are not sent again after your
program was away. The number of players is what the game reports, and some games count bots.
`PlayersJoined`, `PlayersLeft` and `ScoreboardChanged` come only when you track them, as
below, or name them in `StreamOptions.Events`.

## Show the current state without asking for it

With `Track` the stream keeps your servers up to date for you. It reads them once when it
connects, then changes them as events arrive. There is nothing to poll. Every 10 minutes it
reads them again, only to notice servers you added or removed.

```go
var stream *enum.Stream
stream = client.Stream(enum.StreamOptions{
	Track:     enum.TrackServers,
	OnConnect: func() { fmt.Println("Watching", len(stream.Servers()), "servers") },
})
for event, err := range stream.Events(ctx) {
	if err != nil {
		return err
	}
	if server, ok := stream.Server(event.Server.ID); ok {
		fmt.Println(server.Name, server.Status, server.Map)
	}
}
```

`Servers`, `Server` and `Players` are safe to call from any goroutine, such as the handler
of a slash command, and give you a list of your own to sort. The key must be allowed to
receive events and read servers.

Text that is not known is `""`. Numbers and yes-or-no answers are pointers: nil means the
game does not say, and never 0.

## Who is on

`TrackPlayers` also keeps the names of who is on each server.

```go
stream := client.Stream(enum.StreamOptions{Track: enum.TrackPlayers})
for event, err := range stream.Events(ctx) {
	if err != nil {
		return err
	}
	if joined, ok := event.Data.(enum.PlayersJoined); ok {
		list := stream.Players(event.Server.ID)
		fmt.Println(joined.Names, "joined.", len(list.Players), "names on the list now")
	}
}
```

`State` says why a list has no names: `ListEmpty`, `ListCountOnly` (the game does not send
them), `ListHidden`, `ListOffline` or `ListUnknown`. `Names` is nil when more than 20
players moved at once, and `stream.Players` is right even then. Players choose their names,
so escape them and turn mentions off before they go in a Discord message. For a single
look, use `client.Players`.

For scores, pings and teams, use `TrackScores`. Ask the server whether it has them, so you
need no list of games:

```go
if slices.Contains(server.Capabilities, enum.CanPlayerScore) {
	drawScoreboard(stream.Players(server.ID).Players)
}
```

## A player chart for Discord

`Chart` gives the address of a picture of the last 24 hours. Enum draws and hosts it, and
it needs no key.

```go
image := server.Chart(enum.ChartOptions{Size: "large", Color: "57f287", Version: event.ID})
```

Discord keeps a picture for as long as its address is the same. `Version` changes the
address. Left out, it is the current minute.

## What the stream does for you

- **Reconnects** by itself, and notices a connection that died without a word.
- **Catches up.** With a `Cursor`, the events of the last 7 days that your program missed
  while it was off arrive first, in order. The ones about players do not.
- **Loses nothing.** An event is finished when your loop asks for the next one, and only
  then does the cursor move. If your program crashes in the middle, or you leave the loop
  with `break` or `return`, that one event comes again, with the same `ID`.
- **Tells you when it could not.** If you were away longer than 7 days, `OnResync` gets
  every server as it is now.
- **Leaves nothing running** once the loop has ended.

What went wrong and is being tried again goes to `OnError`, or to `log/slog` if you do not
set it. The functions in `StreamOptions` are called by the goroutine of your loop, so they
need no lock.

## Read and change servers

Adding and removing needs a key that can add and remove servers.

```go
servers, err := client.Servers(ctx)
server, err := client.AddServer(ctx, "your.server.address:27015", "EU 1")
uptime, err := client.Uptime(ctx, server.ID)
page, err := client.PastEvents(ctx, stream.Cursor(), 100)
err = client.RemoveServer(ctx, server.ID)
```

Failures are an `*enum.Error` with a `Code`, a `Status` and a `Message` for you to read:

```go
var refused *enum.Error
if errors.As(err, &refused) && refused.Code == "no_answer" {
	fmt.Println(refused.Message)
}
```

| `Code` | What to do |
|---|---|
| `invalid_key`, `missing_scope` | Check the key and what it may do |
| `invalid_request`, `not_found`, `address_not_public` | Fix the call. `Message` says what is wrong |
| `no_answer` | The server you are adding did not answer. Check its address and that it is running |
| `server_limit` | Your project has all 50 servers it can have. Remove one first |
| `cursor_expired` | The events you asked for are gone. Read the servers, then start from now |
| `rate_limited` | Wait for `RetryAfter` |
| `unavailable`, `internal`, `unreachable` | Our side or the network. Try again later |
| `invalid_message`, `unknown_server`, `unknown_event_type` | The stream refused its options |

The package already waits and tries a few times where that helps. When `ctx` ends, you get
its error.

## Webhooks

Check the signature on the raw body before you trust it.

```go
http.HandleFunc("POST /enum", func(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		return
	}
	event, err := enum.VerifyWebhook(os.Getenv("ENUM_WEBHOOK_SECRET"), r.Header, body)
	if err != nil {
		log.Print(err)
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	w.WriteHeader(http.StatusNoContent) // answer within 10 seconds
	go handle(event)
})
```

Full guide: [enum.gg/docs/developers](https://enum.gg/docs/developers), also as
[Markdown](https://enum.gg/docs/developers.md) for coding assistants.

## Free, with credit

This package is MIT licensed. The Enum API is free. In return, if other people
see the data, show "Powered by enum.gg" in one place they can find: the status
message, the bot's profile or the channel's topic. On a website, make it a link.
The [terms](https://enum.gg/terms) have the details.
