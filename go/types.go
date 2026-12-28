package enum

import "time"

// Text and times the API has no value for are "" and the zero time. Numbers and
// yes-or-no answers are pointers, because 0 and false are answers too: nil means
// that the game or the server does not say.

// Status is whether a server is up. New ones can appear.
type Status string

const (
	StatusOnline  Status = "online"
	StatusOffline Status = "offline"
	// StatusSleeping means its host stopped it and starts it on demand, as free
	// Minecraft hosts do when nobody is on.
	StatusSleeping Status = "sleeping"
	// StatusUnknown means it has not been checked yet.
	StatusUnknown Status = "unknown"
)

// Server is a game server in your project.
type Server struct {
	ID string `json:"id"`
	// Label is the name you gave it, if any.
	Label string `json:"label,omitzero"`
	// Address is what Enum checks, written its way. Show players Join.Address.
	Address string    `json:"address"`
	AddedAt time.Time `json:"addedAt"`
	// Name is what the server calls itself. Whoever runs it chose it, so escape
	// it.
	Name string `json:"name,omitzero"`
	// URL is the server's page on Enum.
	URL string `json:"url"`
	// Join is how players get on. A server that is off keeps it, so look at
	// Status too.
	Join     Join   `json:"join"`
	Game     Game   `json:"game,omitzero"`
	Protocol string `json:"protocol"`
	Status   Status `json:"status"`
	// Players is nil unless the server is online and its game reports players.
	Players *PlayerCount `json:"players"`
	// Password is whether players need one.
	Password *bool  `json:"password"`
	Map      string `json:"map,omitzero"`
	Mode     string `json:"mode,omitzero"`
	Version  string `json:"version,omitzero"`
	// Country is a two-letter code such as "DE".
	Country       string    `json:"country,omitzero"`
	LastCheckedAt time.Time `json:"lastCheckedAt,omitzero"`
	LastOnlineAt  time.Time `json:"lastOnlineAt,omitzero"`
	// Capabilities is what this server can tell you, so you need no table of
	// games. It stays while the server is off.
	Capabilities []Capability `json:"capabilities"`
	// ChartURL is a picture of the last day's players. Chart adds options to it.
	ChartURL string `json:"chartUrl"`
	// ImageURL is a picture for a card: the server's own icon where Enum has
	// one, else the cover of its game.
	ImageURL string `json:"imageUrl,omitzero"`
}

// Join is how players get on a server.
type Join struct {
	// URL is a web link for a Join button. It starts the game or shows the
	// steps. Use it in Discord, whose buttons take only web links.
	URL string `json:"url,omitzero"`
	// LaunchURL starts the game, such as steam://. It is for your own website.
	LaunchURL string `json:"launchUrl,omitzero"`
	// Address is what a player types in the game.
	Address string `json:"address,omitzero"`
}

// Game is what a server runs. It is empty when we cannot tell.
type Game struct {
	Name string `json:"name,omitzero"`
	Slug string `json:"slug,omitzero"`
}

// PlayerCount is the server's own figure. Current can be more than Max.
type PlayerCount struct {
	Current int `json:"current"`
	Max     int `json:"max"`
}

// Capability is something a server can tell you. New ones can appear: ignore
// those you do not know.
type Capability string

const (
	CanPlayerCount Capability = "player_count"
	CanPlayerList  Capability = "player_list"
	CanPlayerScore Capability = "player_score"
	CanPlayerPing  Capability = "player_ping"
	CanPlayerTeam  Capability = "player_team"
	CanPlayerBot   Capability = "player_bot"
	CanCurrentMap  Capability = "current_map"
	CanGameMode    Capability = "game_mode"
	CanVersion     Capability = "version"
	CanPassword    Capability = "password"
)

// ListState says whether it is known who is on a server. New ones can appear:
// treat one you do not know like ListUnknown.
type ListState string

const (
	// ListKnown means Players is everybody.
	ListKnown ListState = "known"
	// ListEmpty means nobody is on.
	ListEmpty ListState = "empty"
	// ListCountOnly means the game or the server sends no names.
	ListCountOnly ListState = "count_only"
	// ListHidden means Enum does not show the names of this server.
	ListHidden ListState = "hidden"
	// ListOffline means the server is off or asleep.
	ListOffline ListState = "offline"
	// ListUnknown means that we cannot say right now.
	ListUnknown ListState = "unknown"
)

// PlayerList is who is on a server.
type PlayerList struct {
	State ListState `json:"state"`
	// Count is the people who are on. It leaves out bots where the game tells
	// them apart.
	Count *int `json:"count"`
	Max   *int `json:"max"`
	// Players is longest on first, then bots. It is empty unless State is
	// ListKnown.
	Players []Player `json:"players"`
	// AsOf is when Enum last looked.
	AsOf time.Time `json:"asOf,omitzero"`
}

// Player is somebody on a server. Several with the same name are one Player,
// which has no score, ping or team.
type Player struct {
	// Name is chosen by the player, so escape it.
	Name string `json:"name"`
	// JoinedAt is zero when they were on before Enum looked.
	JoinedAt time.Time `json:"joinedAt,omitzero"`
	// Score is what the game puts on its scoreboard: kills in one game, points in
	// another. It can be negative.
	Score  *int   `json:"score"`
	PingMs *int   `json:"pingMs"`
	Team   string `json:"team,omitzero"`
	// Bot is true for a player the server runs itself.
	Bot *bool `json:"bot"`
}

// Uptime is in percent. A window is nil until Enum has watched the server for
// all of it.
type Uptime struct {
	Percent24h *float64 `json:"percent24h"`
	Percent7d  *float64 `json:"percent7d"`
	Percent30d *float64 `json:"percent30d"`
}

// EventPage is one page of past events.
type EventPage struct {
	Events []Event `json:"events"`
	// Cursor is what to pass as after next time. It is set even when there are no
	// events.
	Cursor string `json:"cursor"`
	// HasMore means there are more events already.
	HasMore bool `json:"hasMore"`
}
