package enum_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"slices"

	enum "github.com/enum-gg/sdk/go"
)

// Say when a server goes down.
func Example() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	client, err := enum.NewClient(enum.Options{}) // the key is in ENUM_KEY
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
			if data.Reason != enum.ReasonSleeping {
				fmt.Println(name, "went offline")
			}
		case enum.MapChanged:
			fmt.Println(name, "is now on", data.Current)
		}
	}
}

// Keep the state of every server, and draw a scoreboard where there are scores.
func ExampleStream_Players() {
	client, err := enum.NewClient(enum.Options{})
	if err != nil {
		log.Fatal(err)
	}
	var stream *enum.Stream
	stream = client.Stream(enum.StreamOptions{
		Track:     enum.TrackScores,
		OnConnect: func() { fmt.Println("Watching", len(stream.Servers()), "servers") },
	})
	for event, err := range stream.Events(context.Background()) {
		if err != nil {
			log.Fatal(err)
		}
		server, ok := stream.Server(event.Server.ID)
		if !ok || !slices.Contains(server.Capabilities, enum.CanPlayerScore) {
			continue
		}
		for _, player := range stream.Players(server.ID).Players {
			if player.Score != nil { // nil is not 0: the game does not say
				fmt.Println(player.Name, *player.Score)
			}
		}
		fmt.Println(server.Chart(enum.ChartOptions{Size: "large", Version: event.ID}))
	}
}

func ExampleClient_AddServer() {
	client, err := enum.NewClient(enum.Options{})
	if err != nil {
		log.Fatal(err)
	}
	server, err := client.AddServer(context.Background(), "your.server.address:27015", "EU 1")
	var refused *enum.Error
	if errors.As(err, &refused) && refused.Code == "no_answer" {
		log.Fatal(refused.Message)
	}
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(server.Name, server.Status)
}

func ExampleVerifyWebhook() {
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
		w.WriteHeader(http.StatusNoContent) // answer first, then do the slow part
		go fmt.Println(event.Type, event.Server.Name)
	})
	log.Fatal(http.ListenAndServe(":8080", nil))
}
