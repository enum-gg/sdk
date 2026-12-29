package enum

import (
	"encoding/json"
	"time"
)

// EventType says what happened. New ones can appear.
type EventType string

const (
	EventOnline         EventType = "server.online"
	EventOffline        EventType = "server.offline"
	EventMapChanged     EventType = "server.map_changed"
	EventModeChanged    EventType = "server.mode_changed"
	EventVersionChanged EventType = "server.version_changed"
	EventRenamed        EventType = "server.renamed"
	EventFirstPlayer    EventType = "server.first_player"
	EventPlayersChanged EventType = "server.players_changed"
	// The next three come only to a stream that names or tracks them.
	EventPlayersJoined     EventType = "server.players_joined"
	EventPlayersLeft       EventType = "server.players_left"
	EventScoreboardChanged EventType = "server.scoreboard_changed"
	// EventWebhookTest is what the test button in the console sends, and only to
	// a webhook.
	EventWebhookTest EventType = "webhook.test"
)

// Event is one change of a server. Use a type switch on Data to see which.
type Event struct {
	// ID is the same if the event is ever sent twice.
	ID   string    `json:"id"`
	Type EventType `json:"type"`
	// OccurredAt is when it happened, and RecordedAt is when Enum was sure. They
	// are minutes apart for a server that went offline.
	OccurredAt time.Time   `json:"occurredAt"`
	RecordedAt time.Time   `json:"recordedAt,omitzero"`
	ProjectID  string      `json:"projectId"`
	Server     EventServer `json:"server,omitzero"`
	Data       EventData   `json:"data"`
}

// EventServer is the server an event is about.
type EventServer struct {
	ID string `json:"id"`
	// Label is the name you gave it, if any.
	Label string `json:"label,omitzero"`
	// Name is what the server calls itself.
	Name string `json:"name,omitzero"`
}

// EventData is Online, Offline, MapChanged, ModeChanged, VersionChanged,
// Renamed, FirstPlayer, PlayersChanged, PlayersJoined, PlayersLeft,
// ScoreboardChanged, WebhookTest, or Unknown for a type newer than this package.
type EventData interface{ eventData() }

// Online means the server answers again.
type Online struct{}

// Offline means the server has not answered for at least 3 minutes, or that its
// host stopped it.
type Offline struct {
	Reason OfflineReason `json:"reason"`
}

// OfflineReason is why a server is offline.
type OfflineReason string

const (
	ReasonUnreachable OfflineReason = "unreachable"
	// ReasonSleeping is a host stopping an idle server. Most bots should not call
	// that an outage.
	ReasonSleeping OfflineReason = "sleeping"
)

// MapChanged has "" for a side that is not known, like the other changes.
type MapChanged struct {
	Previous string `json:"previous,omitzero"`
	Current  string `json:"current,omitzero"`
}

// ModeChanged is a new game mode.
type ModeChanged struct {
	Previous string `json:"previous,omitzero"`
	Current  string `json:"current,omitzero"`
}

// VersionChanged means the server was updated.
type VersionChanged struct {
	Previous string `json:"previous,omitzero"`
	Current  string `json:"current,omitzero"`
}

// Renamed is a new name for the server.
type Renamed struct {
	Previous string `json:"previous,omitzero"`
	Current  string `json:"current,omitzero"`
}

// FirstPlayer means somebody joined after nobody had been on for at least 10
// minutes. It is sent once each time, and also after you were away. It never says
// who joined: PlayersJoined does.
type FirstPlayer struct {
	// Players is how many are on now.
	Players int `json:"players"`
	// EmptySince is when Enum first saw nobody on.
	EmptySince time.Time `json:"emptySince"`
}

// PlayersChanged is live only: it is not sent again after you were away. The
// number is what the game reports, and some games count bots.
type PlayersChanged struct {
	PreviousPlayers int `json:"previousPlayers"`
	Players         int `json:"players"`
}

// PlayersJoined is everybody who joined between two checks. Live only.
type PlayersJoined struct {
	// Names is nil when it is not known who, when the names are hidden, or when
	// more than 20 moved at once. Players choose them, so escape them.
	Names []string `json:"names"`
	// Count is how many joined.
	Count int `json:"count"`
	// Players is how many are on after it.
	Players int `json:"players"`
}

// PlayersLeft is everybody who left between two checks. Live only.
type PlayersLeft struct {
	// Names is nil as in PlayersJoined.
	Names []string `json:"names"`
	// Count is how many left.
	Count int `json:"count"`
	// Players is how many are on after it.
	Players int `json:"players"`
}

// ScoreboardChanged means a score, ping or team changed, or somebody came or
// went. It is the whole list as it is now. Live only, and at most once a check.
type ScoreboardChanged struct {
	// Rows is nil when the list is too long to send. A Stream with TrackScores
	// reads it for you then.
	Rows []Player `json:"rows"`
	// Players is how many people are on.
	Players int `json:"players"`
}

// WebhookTest is about no server. Answer it like any event.
type WebhookTest struct{}

// Unknown is an event newer than this package. Ignore it, or read JSON.
type Unknown struct{ JSON json.RawMessage }

// MarshalJSON gives back what came.
func (u Unknown) MarshalJSON() ([]byte, error) { return u.JSON.MarshalJSON() }

func (Online) eventData()            {}
func (Offline) eventData()           {}
func (MapChanged) eventData()        {}
func (ModeChanged) eventData()       {}
func (VersionChanged) eventData()    {}
func (Renamed) eventData()           {}
func (FirstPlayer) eventData()       {}
func (PlayersChanged) eventData()    {}
func (PlayersJoined) eventData()     {}
func (PlayersLeft) eventData()       {}
func (ScoreboardChanged) eventData() {}
func (WebhookTest) eventData()       {}
func (Unknown) eventData()           {}

var decoders = map[EventType]func(json.RawMessage) EventData{
	EventOnline:            decode[Online],
	EventOffline:           decode[Offline],
	EventMapChanged:        decode[MapChanged],
	EventModeChanged:       decode[ModeChanged],
	EventVersionChanged:    decode[VersionChanged],
	EventRenamed:           decode[Renamed],
	EventFirstPlayer:       decode[FirstPlayer],
	EventPlayersChanged:    decode[PlayersChanged],
	EventPlayersJoined:     decode[PlayersJoined],
	EventPlayersLeft:       decode[PlayersLeft],
	EventScoreboardChanged: decode[ScoreboardChanged],
	EventWebhookTest:       func(json.RawMessage) EventData { return WebhookTest{} },
}

func decode[T EventData](raw json.RawMessage) EventData {
	var data T
	if json.Unmarshal(raw, &data) != nil {
		return Unknown{raw}
	}
	return data
}

// UnmarshalJSON picks the type of Data by the type of the event.
func (e *Event) UnmarshalJSON(b []byte) error {
	type fields Event
	var in struct {
		*fields
		Data json.RawMessage `json:"data"`
	}
	in.fields = (*fields)(e)
	if err := json.Unmarshal(b, &in); err != nil {
		return err
	}
	if known := decoders[e.Type]; known != nil {
		e.Data = known(in.Data)
	} else {
		e.Data = Unknown{in.Data}
	}
	return nil
}
