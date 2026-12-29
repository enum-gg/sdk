// A live scoreboard, for every server that sends scores. The server says whether it
// does, so there is no list of games here.
package main

import (
	"cmp"
	"context"
	"fmt"
	"log"
	"slices"
	"strings"

	enum "github.com/enum-gg/sdk/go"
)

// Capabilities is what this server can give, also while it is off or empty.
func hasScores(server enum.Server) bool {
	return slices.Contains(server.Capabilities, enum.CanPlayerScore)
}

// A score is what the game calls it: kills in one, points in another. nil means it
// did not say, which is not 0.
func score(player enum.Player) int {
	if player.Score == nil {
		return 0
	}
	return *player.Score
}

func isBot(player enum.Player) bool { return player.Bot != nil && *player.Bot }

// The five best, without bots. Players choose their names: before you put one in a
// Discord message, escape it and turn mentions off.
func show(server enum.Server, players []enum.Player) string {
	name := cmp.Or(server.Label, server.Name, server.ID)
	if !hasScores(server) {
		return name + ": sends no scores"
	}
	players = slices.DeleteFunc(players, isBot)
	slices.SortStableFunc(players, func(a, b enum.Player) int { return cmp.Compare(score(b), score(a)) })
	var rows []string
	for _, player := range players[:min(5, len(players))] {
		row := player.Name
		if player.Score != nil {
			row = fmt.Sprintf("%s %d", player.Name, *player.Score)
		}
		rows = append(rows, row)
	}
	return name + ": " + strings.Join(rows, ", ")
}

func main() {
	client, err := enum.NewClient(enum.Options{})
	if err != nil {
		log.Fatal(err)
	}

	// With scores, stream.Players always has the names and scores of now. It is a
	// message per server about every 30 seconds, so only ask for it to draw scores.
	var stream *enum.Stream
	stream = client.Stream(enum.StreamOptions{
		Track: enum.TrackScores,
		OnConnect: func() {
			for _, server := range stream.Servers() {
				fmt.Println(show(server, stream.Players(server.ID).Players))
			}
		},
	})

	for event, err := range stream.Events(context.Background()) {
		if err != nil {
			log.Fatal(err)
		}
		// Sent after a check that found a score changed. Here a bot edits its message.
		if event.Type != enum.EventScoreboardChanged {
			continue
		}
		server, ok := stream.Server(event.Server.ID)
		if ok && hasScores(server) {
			fmt.Println(show(server, stream.Players(server.ID).Players))
		}
	}
}
