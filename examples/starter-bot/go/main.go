// A status board for your game servers: one message that keeps itself up to date,
// and a line in the channel when a server goes down or comes back.
//
// It does not keep asking Enum how the servers are doing. It reads them when it
// connects, and after that Enum says what changed.
//
// One bot covers all your servers. To split them over channels, see "More than one
// channel" in README.md.
package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"maps"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"
	"unicode/utf16"

	"github.com/bwmarrin/discordgo"
	enum "github.com/enum-gg/sdk/go"
)

var (
	discord *discordgo.Session
	stream  *enum.Stream          // your servers as they are now, from any goroutine
	groups  map[string][]string   // channels.json: a channel id, and its servers
	boards  = map[string]*Board{} // by channel id
)

var errToken = errors.New("Discord refused DISCORD_TOKEN. In the developer portal " +
	"choose Bot, then Reset Token, and put the new one in .env")

// --- what Discord shows ------------------------------------------------------

type look struct {
	mark, word string
	color      int
}

var looks = map[enum.Status]look{
	enum.StatusOnline:   {"🟢", "Online", 0x57f287},
	enum.StatusOffline:  {"🔴", "Offline", 0xff4d4d},
	enum.StatusSleeping: {"🌙", "Sleeping", 0x99aab5},
	enum.StatusUnknown:  {"⚪", "Not checked yet", 0x99aab5},
}

// Strangers write server names, so nothing in them may format text or make links.
var markdown = strings.NewReplacer(`\`, `\\`, `*`, `\*`, `_`, `\_`, `~`, `\~`,
	"`", "\\`", `|`, `\|`, `<`, `\<`, `>`, `\>`, `[`, `\[`, `]`, `\]`,
	`(`, `\(`, `)`, `\)`, `#`, `\#`, `:`, `\:`)

// named is what an event says about its server, for a server from the list.
func named(s enum.Server) enum.EventServer {
	return enum.EventServer{ID: s.ID, Label: s.Label, Name: s.Name}
}

func nameOf(s enum.EventServer) string { return cmp.Or(s.Label, s.Name, s.ID) }

// isServer says whether channels.json means this server. It can use the name or the id.
func isServer(name string, s enum.EventServer) bool {
	same := func(given string) bool {
		return given != "" && strings.EqualFold(strings.TrimSpace(given), strings.TrimSpace(name))
	}
	return name == s.ID || same(s.Label) || same(s.Name)
}

// channelIDs is where a server shows. One that channels.json leaves out goes to
// CHANNEL_ID.
func channelIDs(s enum.EventServer) []string {
	var ids []string
	for id, names := range groups {
		if slices.ContainsFunc(names, func(name string) bool { return isServer(name, s) }) {
			ids = append(ids, id)
		}
	}
	if ids == nil {
		return []string{os.Getenv("CHANNEL_ID")}
	}
	return ids
}

func alert(event enum.Event) {
	var text string
	name := markdown.Replace(nameOf(event.Server))
	switch data := event.Data.(type) {
	case enum.Offline:
		// A free host putting an empty server to sleep is not an outage.
		if data.Reason == enum.ReasonSleeping {
			return
		}
		text = fmt.Sprintf("🔴 **%s** went offline", name)
	case enum.Online:
		text = fmt.Sprintf("🟢 **%s** is online", name)
	default:
		return
	}
	// Discord shows this as "3 minutes ago". After a restart it can be days.
	text += fmt.Sprintf(" <t:%d:R>", event.OccurredAt.Unix())
	// Nothing in a name may ping anybody either.
	nobody := &discordgo.MessageAllowedMentions{Parse: []discordgo.AllowedMentionType{}}
	for _, id := range channelIDs(event.Server) {
		_, err := discord.ChannelMessageSendComplex(id, &discordgo.MessageSend{
			Content:         text,
			AllowedMentions: nobody,
		})
		if err != nil {
			log.Println("Alert not posted:", err)
		}
	}
}

func lookOf(s enum.Server) look {
	if l, ok := looks[s.Status]; ok {
		return l
	}
	return looks[enum.StatusUnknown]
}

func canJoin(s enum.Server) bool { return s.Status == enum.StatusOnline && s.Join.URL != "" }

// Password is nil when the game does not say.
func locked(s enum.Server) bool { return s.Password != nil && *s.Password }

// flag turns "DE" into its flag.
func flag(country string) string {
	if country == "" {
		return ""
	}
	var out []rune
	for _, letter := range country {
		out = append(out, 0x1F1A5+letter)
	}
	return string(out) + " "
}

func clip(text string, most int) string {
	letters := []rune(text)
	return string(letters[:min(len(letters), most)])
}

func box(text string) string {
	return "```" + clip(strings.ReplaceAll(text, "`", "'"), 60) + "```"
}

// card shows one server. Change this to change how the bot looks.
func card(s enum.Server) *discordgo.MessageEmbed {
	look := lookOf(s)
	// The last 24 hours. A new version makes Discord load a new picture.
	chart := s.Chart(enum.ChartOptions{
		Color: "57f287", HideTitle: true, Version: fmt.Sprint(time.Now().Unix() / 600),
	})
	status := strings.TrimSpace(s.Game.Name + " " + look.mark + " " + look.word)
	embed := &discordgo.MessageEmbed{
		Author: &discordgo.MessageEmbedAuthor{Name: status},
		Title:  flag(s.Country) + clip(nameOf(named(s)), 120),
		URL:    s.URL,
		Color:  look.color,
		Image:  &discordgo.MessageEmbedImage{URL: chart},
	}
	if s.ImageURL != "" {
		embed.Thumbnail = &discordgo.MessageEmbedThumbnail{URL: s.ImageURL}
	}
	if s.Status != enum.StatusOnline && !s.LastOnlineAt.IsZero() {
		embed.Description = fmt.Sprintf("Last online <t:%d:R>", s.LastOnlineAt.Unix())
	}
	add := func(name, value string) {
		field := &discordgo.MessageEmbedField{Name: name, Value: value, Inline: true}
		embed.Fields = append(embed.Fields, field)
	}
	if s.Map != "" {
		add("Map", box(s.Map))
	}
	if s.Players != nil {
		add("Players", box(fmt.Sprintf("%d / %d", s.Players.Current, s.Players.Max)))
	}
	if s.Mode != "" {
		add("Mode", box(s.Mode))
	}
	if locked(s) {
		add("Locked", box("yes"))
	}
	if s.Join.Address != "" {
		add("Address", "`"+s.Join.Address+"`")
	}
	return embed
}

// line shows a server in one line, for a channel with too many of them for cards.
func line(s enum.Server) string {
	line := fmt.Sprintf("%s **%s** ", lookOf(s).mark, markdown.Replace(nameOf(named(s))))
	if s.Players != nil {
		line += fmt.Sprintf("%d/%d", s.Players.Current, s.Players.Max)
	} else {
		line += string(s.Status)
	}
	if s.Map != "" {
		line += " on " + markdown.Replace(s.Map)
	}
	if locked(s) {
		line += " 🔒"
	}
	// Join.URL is a web link that starts the game. Discord takes no steam:// links.
	if canJoin(s) {
		return line + fmt.Sprintf(" [Join](%s)", s.Join.URL)
	}
	return line + fmt.Sprintf(" [Details](%s)", s.URL)
}

func list(mine []enum.Server) string {
	var lines []string
	used := 0
	for _, server := range mine {
		line := line(server)
		// Discord allows 4096 characters, and counts an emoji as two.
		used += len(utf16.Encode([]rune(line))) + 1
		if used > 4000 {
			lines = append(lines, fmt.Sprintf("and %d more", len(mine)-len(lines)))
			break
		}
		lines = append(lines, line)
	}
	return strings.Join(lines, "\n")
}

// joinButtons has 5 in a row, which is what Discord allows.
func joinButtons(mine []enum.Server) []discordgo.MessageComponent {
	var buttons []discordgo.MessageComponent
	for _, server := range mine {
		if !canJoin(server) {
			continue
		}
		label := "Join"
		if len(mine) > 1 {
			label = "Join " + clip(nameOf(named(server)), 30)
		}
		buttons = append(buttons, discordgo.Button{
			Style: discordgo.LinkButton,
			Label: label,
			Emoji: &discordgo.ComponentEmoji{Name: "🚀"},
			URL:   server.Join.URL,
		})
	}
	rows := []discordgo.MessageComponent{} // empty, not nil: that takes old ones away
	for row := range slices.Chunk(buttons, 5) {
		rows = append(rows, discordgo.ActionsRow{Components: row})
	}
	return rows
}

// Board is the status message in one channel.
type Board struct {
	channel *discordgo.Channel
	message string        // its id, empty until there is one
	changed chan struct{} // holds one: many changes become one edit
}

func (b *Board) file() string { return "data/message-" + b.channel.ID + ".txt" }

func (b *Board) update() {
	select {
	case b.changed <- struct{}{}:
	default:
	}
}

// content is what the message shows: cards with buttons to join, or a list. It is nil
// when this channel needs no board, because every server has a channel of its own.
func (b *Board) content() *discordgo.MessageSend {
	servers := stream.Servers()
	var mine []enum.Server
	for _, server := range servers {
		if slices.Contains(channelIDs(named(server)), b.channel.ID) {
			mine = append(mine, server)
		}
	}
	if len(mine) == 0 && len(servers) > 0 && b.message == "" {
		return nil
	}
	content := &discordgo.MessageSend{Components: []discordgo.MessageComponent{}}
	text := ""
	switch {
	case len(servers) == 0:
		text = "No servers yet. Add one at https://enum.gg/console/developers"
	case len(mine) == 0:
		text = "No servers in this channel."
	case len(mine) > 10: // Discord allows 10 cards in a message
		text = list(mine)
	default:
		for _, server := range mine {
			content.Embeds = append(content.Embeds, card(server))
		}
		content.Components = joinButtons(mine)
	}
	if text != "" {
		content.Embeds = []*discordgo.MessageEmbed{{Title: "Servers", Description: text}}
	}
	// The API is free and asks for this credit.
	last := content.Embeds[len(content.Embeds)-1]
	last.Footer = &discordgo.MessageEmbedFooter{Text: "Powered by enum.gg"}
	last.Timestamp = time.Now().Format(time.RFC3339)
	return content
}

// keep edits the message when something changed, at most every 10 seconds. It ends
// when Discord no longer takes the token.
func (b *Board) keep() error {
	for range b.changed {
		err := b.show()
		if hasStatus(err, http.StatusUnauthorized) {
			return errToken
		}
		if err != nil {
			log.Printf("Board in #%s not updated, trying again: %v", b.channel.Name, err)
			b.update()
		}
		// Discord limits how often a message may change. What happens meanwhile
		// becomes one edit.
		time.Sleep(10 * time.Second)
	}
	return nil
}

func (b *Board) show() error {
	content := b.content()
	if content == nil {
		return nil
	}
	if b.message != "" {
		_, err := discord.ChannelMessageEditComplex(&discordgo.MessageEdit{
			Channel: b.channel.ID, ID: b.message, Embeds: &content.Embeds, Components: &content.Components,
		})
		if !hasStatus(err, http.StatusNotFound) {
			return err
		}
		b.message = "" // somebody deleted it
	}
	sent, err := discord.ChannelMessageSendComplex(b.channel.ID, content)
	if err != nil {
		return err
	}
	b.message = sent.ID
	return os.WriteFile(b.file(), []byte(sent.ID), 0o600)
}

// updateAll updates every board, and says when channels.json names no server.
func updateAll(servers []enum.Server) {
	for _, board := range boards {
		board.update()
	}
	for _, names := range groups {
		for _, name := range names {
			if !slices.ContainsFunc(servers, func(s enum.Server) bool { return isServer(name, named(s)) }) {
				log.Printf("channels.json has %q, but no server in your project "+
					"has that name or id.", name)
			}
		}
	}
}

func watching() string {
	var where []string
	for _, board := range boards {
		where = append(where, "#"+board.channel.Name)
	}
	slices.Sort(where)
	return fmt.Sprintf("Watching %d servers in %s.", len(stream.Servers()), strings.Join(where, ", "))
}

func hasStatus(err error, status int) bool {
	var refused *discordgo.RESTError
	return errors.As(err, &refused) && refused.Response.StatusCode == status
}

// --- running -----------------------------------------------------------------

// loadSettings reads .env. A host can also set them another way.
func loadSettings() {
	file, _ := os.ReadFile(".env")
	for line := range strings.Lines(strings.TrimPrefix(string(file), "\ufeff")) {
		name, value, isSetting := strings.Cut(line, "=")
		if !isSetting || strings.HasPrefix(line, "#") {
			continue
		}
		name = strings.TrimSpace(name)
		if _, isSet := os.LookupEnv(name); !isSet {
			os.Setenv(name, strings.Trim(strings.TrimSpace(value), `"'`))
		}
	}
	var missing []string
	for _, name := range []string{"ENUM_KEY", "DISCORD_TOKEN", "CHANNEL_ID"} {
		if os.Getenv(name) == "" {
			missing = append(missing, name)
		}
	}
	if missing != nil {
		log.Fatal(strings.Join(missing, ", "),
			" not set. Copy .env.example to .env in this folder and fill it in.")
	}
}

func main() {
	loadSettings()
	if err := os.MkdirAll("data", 0o755); err != nil {
		log.Fatal(err)
	}
	file, err := os.ReadFile("channels.json")
	if err == nil {
		err = json.Unmarshal(file, &groups)
	}
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		log.Fatal("channels.json is not right: ", err)
	}

	client, err := enum.NewClient(enum.Options{}) // it reads ENUM_KEY
	if err != nil {
		log.Fatal(err)
	}
	stream = client.Stream(enum.StreamOptions{
		// The last event we handled, so that a restart carries on from it.
		Cursor: enum.FileCursor("data/cursor.txt"),
		// Track keeps stream.Servers() up to date from the events. It reads the whole
		// list when it connects, and every 10 minutes to notice what you added.
		Track:        enum.TrackServers,
		OnServers:    updateAll,
		OnConnect:    func() { log.Println(watching()) },
		OnDisconnect: func(err error) { log.Println("Disconnected, trying again:", err) },
	})

	discord, err = discordgo.New("Bot " + os.Getenv("DISCORD_TOKEN"))
	if err != nil {
		log.Fatal(err)
	}
	discord.Identify.Intents = discordgo.IntentsNone // it posts, and reads nothing
	ids := slices.Sorted(maps.Keys(groups))
	for _, id := range append(ids, os.Getenv("CHANNEL_ID")) {
		channel, err := discord.Channel(id)
		if hasStatus(err, http.StatusUnauthorized) {
			log.Fatal(errToken)
		}
		if err != nil {
			log.Fatalf("Can't open channel %s. Is your bot in that Discord, "+
				"and can it see the channel? %v", id, err)
		}
		board := &Board{channel: channel, changed: make(chan struct{}, 1)}
		message, _ := os.ReadFile(board.file()) // the board from before a restart
		board.message = string(message)
		boards[id] = board
	}
	// This shows the bot as online. It connects again by itself.
	if err := discord.Open(); err != nil {
		log.Fatalf("Could not connect to Discord: %v. "+
			"4004 means DISCORD_TOKEN is no longer valid.", err)
	}

	stopped, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	context.AfterFunc(stopped, stop) // a second Ctrl+C stops it at once
	ctx, fail := context.WithCancelCause(stopped)
	for _, board := range boards {
		go func() { fail(board.keep()) }()
	}
	for event, err := range stream.Events(ctx) {
		// A dropped connection comes back on its own. A revoked key does not.
		if err != nil {
			fail(err)
			break
		}
		for _, id := range channelIDs(event.Server) {
			boards[id].update()
		}
		alert(event)
	}
	discord.Close()
	// Nobody stopped it, so say why it ends. That is better than a message that no
	// longer changes.
	if stopped.Err() == nil {
		log.Fatal(context.Cause(ctx))
	}
}
