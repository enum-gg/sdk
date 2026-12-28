// A status board for your game servers: one message that keeps itself up to date,
// and a line in the channel when a server goes down or comes back.
//
// It does not keep asking Enum how the servers are doing. It reads them when it
// connects, and after that Enum says what changed. That part is in enum.go.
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
)

var (
	discord *discordgo.Session
	groups  map[string][]string   // channels.json: a channel id, and its servers
	boards  = map[string]*Board{} // by channel id
)

var errToken = errors.New("Discord refused DISCORD_TOKEN. In the developer portal " +
	"choose Bot, then Reset Token, and put the new one in .env")

// --- what Discord shows ------------------------------------------------------

var mark = map[string]string{
	"online": "🟢", "offline": "🔴", "sleeping": "🌙", "unknown": "⚪",
}

// Strangers write server names, so nothing in them may format text or make links.
var markdown = strings.NewReplacer(`\`, `\\`, `*`, `\*`, `_`, `\_`, `~`, `\~`,
	"`", "\\`", `|`, `\|`, `<`, `\<`, `>`, `\>`, `[`, `\[`, `]`, `\]`,
	`(`, `\(`, `)`, `\)`, `#`, `\#`, `:`, `\:`)

// Brackets would end a link, so they go when the name is one.
var noBrackets = strings.NewReplacer(`[`, ``, `]`, ``)

func (s *Server) name() string { return *cmp.Or(s.Label, s.Name, &s.ID) }

// is says whether channels.json means this server. It can use the name or the id.
func (s *Server) is(name string) bool {
	same := func(given *string) bool {
		return given != nil &&
			strings.EqualFold(strings.TrimSpace(*given), strings.TrimSpace(name))
	}
	return name == s.ID || same(s.Label) || same(s.Name)
}

// channelIDs is where a server shows. One that channels.json leaves out goes to
// CHANNEL_ID.
func (s *Server) channelIDs() []string {
	var ids []string
	for id, names := range groups {
		if slices.ContainsFunc(names, s.is) {
			ids = append(ids, id)
		}
	}
	if ids == nil {
		return []string{os.Getenv("CHANNEL_ID")}
	}
	return ids
}

func alert(event Event) {
	var text string
	name := markdown.Replace(event.Server.name())
	// A free host putting an empty server to sleep is not an outage.
	switch {
	case event.Type == "server.offline" && event.Data.Reason != "sleeping":
		text = fmt.Sprintf("🔴 **%s** went offline", name)
	case event.Type == "server.online":
		text = fmt.Sprintf("🟢 **%s** is online", name)
	default:
		return
	}
	// Discord shows this as "3 minutes ago". After a restart it can be days.
	text += fmt.Sprintf(" <t:%d:R>", event.OccurredAt.Unix())
	// Nothing in a name may ping anybody either.
	nobody := &discordgo.MessageAllowedMentions{Parse: []discordgo.AllowedMentionType{}}
	for _, id := range event.Server.channelIDs() {
		_, err := discord.ChannelMessageSendComplex(id, &discordgo.MessageSend{
			Content:         text,
			AllowedMentions: nobody,
		})
		if err != nil {
			log.Println("Alert not posted:", err)
		}
	}
}

func (s *Server) line() string {
	name := markdown.Replace(noBrackets.Replace(s.name()))
	line := fmt.Sprintf("%s [%s](%s) ", mark[s.Status], name, s.URL)
	if s.Players != nil {
		line += fmt.Sprintf("%d/%d", s.Players.Current, s.Players.Max)
	} else {
		line += s.Status
	}
	if s.Map != nil {
		line += ", " + markdown.Replace(*s.Map)
	}
	if s.Password != nil && *s.Password {
		line += " 🔒"
	}
	// Join.URL is a web link that starts the game. Discord takes no steam:// links.
	if s.Status == "online" && s.Join.URL != nil {
		line += fmt.Sprintf(" [Join](%s)", *s.Join.URL)
	}
	return line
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

// embed is nil when this channel needs no board, because every server has a channel
// of its own.
func (b *Board) embed() *discordgo.MessageEmbed {
	mu.Lock()
	defer mu.Unlock()
	var lines []string
	mine, used := 0, 0
	for _, server := range servers {
		if !slices.Contains(server.channelIDs(), b.channel.ID) {
			continue
		}
		mine++
		line := server.line()
		// Discord allows 4096 characters, and counts an emoji as two.
		used += len(utf16.Encode([]rune(line))) + 1
		if used <= 4000 {
			lines = append(lines, line)
		}
	}
	switch {
	case len(servers) == 0:
		lines = []string{"No servers yet. Add one at https://enum.gg/console/developers"}
	case mine == 0 && b.message == "":
		return nil
	case mine == 0:
		lines = []string{"No servers in this channel."}
	case mine > len(lines):
		lines = append(lines, fmt.Sprintf("and %d more", mine-len(lines)))
	}
	// The API is free and asks for the credit in the footer.
	return &discordgo.MessageEmbed{
		Title:       "Servers",
		Description: strings.Join(lines, "\n"),
		Timestamp:   time.Now().Format(time.RFC3339),
		Footer:      &discordgo.MessageEmbedFooter{Text: "Powered by enum.gg"},
	}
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
	embed := b.embed()
	if embed == nil {
		return nil
	}
	if b.message != "" {
		_, err := discord.ChannelMessageEditEmbed(b.channel.ID, b.message, embed)
		if !hasStatus(err, http.StatusNotFound) {
			return err
		}
		b.message = "" // somebody deleted it
	}
	sent, err := discord.ChannelMessageSendEmbed(b.channel.ID, embed)
	if err != nil {
		return err
	}
	b.message = sent.ID
	return save(b.file(), sent.ID)
}

// updateAll updates every board, and says when channels.json names no server.
func updateAll() {
	mu.Lock()
	defer mu.Unlock()
	for _, board := range boards {
		board.update()
	}
	for _, names := range groups {
		for _, name := range names {
			found := slices.ContainsFunc(servers, func(s *Server) bool { return s.is(name) })
			if !found {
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
	mu.Lock()
	defer mu.Unlock()
	return fmt.Sprintf("Watching %d servers in %s.", len(servers), strings.Join(where, ", "))
}

func hasStatus(err error, status int) bool {
	var refused *discordgo.RESTError
	return errors.As(err, &refused) && refused.Response.StatusCode == status
}

// --- running -----------------------------------------------------------------

// loadSettings reads .env. A host can also set them another way.
func loadSettings() {
	file, _ := os.ReadFile(".env")
	for line := range strings.Lines(string(file)) {
		name, value, isSetting := strings.Cut(line, "=")
		if !isSetting || strings.HasPrefix(line, "#") {
			continue
		}
		name = strings.TrimSpace(name)
		if _, isSet := os.LookupEnv(name); !isSet {
			os.Setenv(name, strings.TrimSpace(value))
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
	api = cmp.Or(os.Getenv("ENUM_URL"), "https://api.enum.gg")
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

	discord, err = discordgo.New("Bot " + os.Getenv("DISCORD_TOKEN"))
	if err != nil {
		log.Fatal(err)
	}
	discord.Identify.Intents = discordgo.IntentsNone // it posts, and reads nothing
	channelIDs := slices.Sorted(maps.Keys(groups))
	for _, id := range append(channelIDs, os.Getenv("CHANNEL_ID")) {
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

	// None of these ends unless something is wrong. Stop then, and say why, rather
	// than leave a message that no longer changes.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	failed := make(chan error)
	for _, board := range boards {
		go func() { failed <- board.keep() }()
	}
	go func() { failed <- stayConnected(ctx) }()
	go readAgain(ctx)
	select {
	case err = <-failed:
	case <-ctx.Done():
	}
	stop() // a second Ctrl+C stops it at once
	discord.Close()
	if err != nil {
		log.Fatal(err)
	}
}
