package enum

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestTheKeyStaysOutOfLogsAndOffPlainHTTP(t *testing.T) {
	client, err := NewClient(Options{Key: "enum_secret"})
	if err != nil {
		t.Fatal(err)
	}
	stream := client.Stream(StreamOptions{})
	for _, text := range []string{fmt.Sprintf("%v %+v %#v", client, client, client), fmt.Sprintf("%+v %#v", *client, stream.client), toJSON(client)} {
		if strings.Contains(text, "enum_secret") {
			t.Fatal("the key is in ", text)
		}
	}
	for _, base := range []string{"http://api.enum.gg", "api.enum.gg", "ftp://localhost", "https://", "http://localhost.evil.com", ":"} {
		if _, err := NewClient(Options{Key: "k", BaseURL: base}); err == nil {
			t.Errorf("took %q", base)
		}
	}
	for _, base := range []string{"https://x.test/", "http://localhost:1", "http://127.0.0.1:1", "http://[::1]:1"} {
		if _, err := NewClient(Options{Key: "k", BaseURL: base}); err != nil {
			t.Errorf("%q: %v", base, err)
		}
	}
	t.Setenv("ENUM_KEY", "")
	if _, err := NewClient(Options{}); err == nil || !strings.Contains(err.Error(), "ENUM_KEY") {
		t.Fatal(err)
	}
	t.Setenv("ENUM_KEY", "enum_env")
	t.Setenv("ENUM_URL", "http://localhost:7")
	if client, err = NewClient(Options{}); err != nil || client.base != "http://localhost:7" {
		t.Fatal(client, err)
	}
}

func TestDoesNotFollowARedirectWithTheKey(t *testing.T) {
	other := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { t.Error("followed to ", r.URL) }))
	defer other.Close()
	f := newFake(t)
	f.rest = func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL, http.StatusTemporaryRedirect)
	}
	if err := f.client.RemoveServer(t.Context(), "s"); !isCode(err, "unreachable") {
		t.Fatal(err)
	}
}

func TestCalls(t *testing.T) {
	f := newFake(t)
	var bodies log[string]
	f.rest = func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		bodies.add(string(body))
		switch {
		case r.Method == http.MethodDelete:
			w.WriteHeader(204)
		case r.URL.Query().Get("cursor") == "next/1":
			answer(w, 200, `{"servers":[{"id":"b"}],"nextCursor":null}`)
		case r.Method == http.MethodGet && r.URL.Path == "/v1/servers":
			answer(w, 200, `{"servers":[{"id":"a"}],"nextCursor":"next/1"}`)
		default:
			answer(w, 200, `{"id":"s","events":[],"cursor":"evt_1","hasMore":true,"percent7d":0,"state":"empty","count":0}`)
		}
	}
	ctx := t.Context()
	servers, err := f.client.Servers(ctx)
	if err != nil || len(servers) != 2 || servers[1].ID != "b" {
		t.Fatal(servers, err)
	}
	if s, err := f.client.Server(ctx, "a/b"); err != nil || s.ID != "s" {
		t.Fatal(s, err)
	}
	for _, label := range []string{"", "Main server"} {
		if _, err := f.client.AddServer(ctx, "198.51.100.7:27015", label); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.client.RemoveServer(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if up, err := f.client.Uptime(ctx, "a"); err != nil || up.Percent7d == nil || *up.Percent7d != 0 || up.Percent24h != nil {
		t.Fatal(up, err)
	}
	if list, err := f.client.Players(ctx, "a"); err != nil || list.Count == nil || list.Max != nil {
		t.Fatal(list, err)
	}
	for _, after := range []string{"", "evt_0"} {
		if page, err := f.client.PastEvents(ctx, after, len(after)); err != nil || page.Cursor != "evt_1" || !page.HasMore {
			t.Fatal(page, err)
		}
	}
	equal(t, "calls", f.readsSoFar(), []string{
		"GET /v1/servers?limit=200", "GET /v1/servers?limit=200&cursor=next%2F1", "GET /v1/servers/a%2Fb",
		"POST /v1/servers", "POST /v1/servers", "DELETE /v1/servers/a", "GET /v1/servers/a/uptime", "GET /v1/servers/a/players",
		"GET /v1/events?", "GET /v1/events?after=evt_0&limit=5",
	})
	equal(t, "added", bodies.get()[3:5], []string{`{"address":"198.51.100.7:27015"}`, `{"address":"198.51.100.7:27015","label":"Main server"}`})
}

func TestTriesAgainOnlyWhereThatHelps(t *testing.T) {
	f := newFake(t)
	status, after := 429, "1"
	f.rest = func(w http.ResponseWriter, _ *http.Request) {
		if len(f.readsSoFar()) == 3 {
			answer(w, 201, `{"id":"s"}`)
			return
		}
		w.Header().Set("Retry-After", after)
		answer(w, status, `{"error":"rate_limited","message":"slow"}`)
	}
	start := time.Now()
	if s, err := f.client.AddServer(t.Context(), "a:1", ""); err != nil || s.ID != "s" {
		t.Fatal(s, err)
	}
	if took := time.Since(start); took < 2*time.Second {
		t.Fatalf("waited %s, and the API said a second each time", took)
	}
	calls := func(status2 int, after2 string, call func() error) int {
		f.set(func() { f.reads = []string{"", "", ""}; status, after = status2, after2 })
		if err := call(); err == nil {
			t.Fatal("no error")
		}
		return len(f.readsSoFar()) - 3
	}
	add := func() error { _, err := f.client.AddServer(t.Context(), "a:1", ""); return err }
	get := func() error { _, err := f.client.Server(t.Context(), "a"); return err }
	equal(t, "a write that may have worked", calls(503, "", add), 1)
	equal(t, "a read", calls(503, "", get), 3)
	equal(t, "a read that is wrong", calls(404, "", get), 1)
	equal(t, "a wait that is long", calls(429, "31", get), 1)
}

func TestCancelledCall(t *testing.T) {
	f := newFake(t)
	f.rest = func(w http.ResponseWriter, _ *http.Request) { answer(w, 503, `{}`) }
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if _, err := f.client.Servers(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}

func TestAnswersWeCannotRead(t *testing.T) {
	f := newFake(t)
	f.rest = func(w http.ResponseWriter, _ *http.Request) { answer(w, 200, "<html>") }
	_, err := f.client.Server(t.Context(), "s")
	if e, ok := errors.AsType[*Error](err); !ok || e.Code != "internal" || e.Status != 200 {
		t.Fatal(err)
	}
	f.rest = func(w http.ResponseWriter, _ *http.Request) { answer(w, 404, "<html>") }
	_, err = f.client.Server(t.Context(), "s")
	if e, ok := errors.AsType[*Error](err); !ok || e.Code != "internal" || e.Status != 404 {
		t.Fatal(err)
	}
	client, _ := NewClient(Options{Key: "k", BaseURL: "http://127.0.0.1:1"})
	if err := client.RemoveServer(t.Context(), "s"); !isCode(err, "unreachable") || errors.Unwrap(err) == nil {
		t.Fatal(err)
	}
}

func TestChart(t *testing.T) {
	s := Server{ChartURL: "https://api.enum.gg/v1/charts/abc.png"}
	equal(t, "chart", s.Chart(ChartOptions{Size: "large", Background: "#1a2b3c", Color: "ff0000", Hours: 12, HideTitle: true, Version: "evt_1"}),
		"https://api.enum.gg/v1/charts/abc.png?background=1a2b3c&color=ff0000&hours=12&size=large&title=off&v=evt_1")
	if got := s.Chart(ChartOptions{}); !regexp.MustCompile(`^https://api\.enum\.gg/v1/charts/abc\.png\?v=[0-9a-z]+$`).MatchString(got) {
		t.Fatal(got)
	}
}

// Every published example is read into our types and written again. Whatever is
// missing or spelled differently shows, and so does a null that became a 0.
func TestPublishedExamples(t *testing.T) {
	const dir = "../../pkg/publicapi/spec/examples"
	files, err := os.ReadDir(dir)
	if err != nil {
		t.Skip("the published examples are not part of this copy")
	}
	types := map[string]any{
		"ChangeEvent.json": &Event{}, "OfflineEvent.json": &Event{}, "OnlineEvent.json": &Event{}, "PlayersEvent.json": &Event{},
		"FirstPlayerEvent.json": &Event{}, "RosterEvent.json": &Event{}, "ScoreboardEvent.json": &Event{}, "WebhookTest.json": &Event{},
		"EventList.json": &EventPage{}, "PlayerList.json": &PlayerList{}, "Server.json": &Server{}, "Uptime.json": &Uptime{},
	}
	wrapped := map[string]func(t *testing.T, raw []byte){
		"ServerList.json": func(t *testing.T, raw []byte) {
			var page struct{ Servers []Server }
			if err := json.Unmarshal(raw, &page); err != nil || len(page.Servers) != 1 || page.Servers[0].Players.Max != 24 {
				t.Fatal(page, err)
			}
		},
		"EventMessage.json": func(t *testing.T, raw []byte) {
			var m message
			var e Event
			if err := errors.Join(json.Unmarshal(raw, &m), json.Unmarshal(m.Event, &e)); err != nil || m.Type != "event" || mapOf(e) != "de_inferno" {
				t.Fatal(m, err)
			}
		},
		"Subscribed.json":     isMessage("subscribed"),
		"ResyncRequired.json": isMessage("resync_required"),
		"StreamError.json": func(t *testing.T, raw []byte) {
			var m message
			if err := json.Unmarshal(raw, &m); err != nil || m.Type != "error" || m.Error != "unknown_server" || m.Message == "" {
				t.Fatal(m, err)
			}
		},
		"Error.json": func(t *testing.T, raw []byte) {
			if e := refusal(422, nil, raw); e.Code != "no_answer" || !strings.Contains(e.Message, "Nothing answered") {
				t.Fatal(e)
			}
		},
		// These two are what we send.
		"AddServer.json": func(t *testing.T, raw []byte) {
			f := newFake(t)
			f.rest = func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				equal(t, "body", json.RawMessage(body), json.RawMessage(raw))
				answer(w, 200, `{}`)
			}
			if _, err := f.client.AddServer(t.Context(), "198.51.100.7:27015", "Main server"); err != nil {
				t.Fatal(err)
			}
		},
		"Subscribe.json": func(t *testing.T, raw []byte) {
			var want subscribeMessage
			if err := json.Unmarshal(raw, &want); err != nil {
				t.Fatal(err)
			}
			f := newFake(t)
			path := filepath.Join(t.TempDir(), "cursor")
			if err := FileCursor(path).Save(t.Context(), want.After); err != nil {
				t.Fatal(err)
			}
			follow(t, f.quick(StreamOptions{Servers: want.Servers, Events: []EventType{EventOnline, EventOffline}, Cursor: FileCursor(path)}), nil)
			until(t, "a subscription", func() bool { return len(f.askedSoFar()) == 1 })
			equal(t, "subscribe", f.askedSoFar()[0], want)
		},
	}
	for _, file := range files {
		t.Run(file.Name(), func(t *testing.T) {
			raw, err := os.ReadFile(filepath.Join(dir, file.Name()))
			if err != nil {
				t.Fatal(err)
			}
			if check := wrapped[file.Name()]; check != nil {
				check(t, raw)
				return
			}
			into := types[file.Name()]
			if into == nil {
				t.Fatal("has no type here")
			}
			if err := json.Unmarshal(raw, into); err != nil {
				t.Fatal(err)
			}
			var got, want any
			if err := errors.Join(json.Unmarshal([]byte(toJSON(into)), &got), json.Unmarshal(raw, &want)); err != nil {
				t.Fatal(err)
			}
			if file.Name() == "WebhookTest.json" {
				want.(map[string]any)["data"] = map[string]any{} // it has none, and our Event always has
			}
			equal(t, "read and written again", noNulls(got), noNulls(want))
		})
	}
}

func isMessage(typ string) func(*testing.T, []byte) {
	return func(t *testing.T, raw []byte) {
		var m message
		if err := json.Unmarshal(raw, &m); err != nil || m.Type != typ || m.Cursor != "evt_00000000a1b2e" {
			t.Fatal(m, err)
		}
	}
}

func noNulls(v any) any {
	switch v := v.(type) {
	case map[string]any:
		for key, value := range v {
			if value == nil {
				delete(v, key)
			} else {
				noNulls(value)
			}
		}
	case []any:
		for _, value := range v {
			noNulls(value)
		}
	}
	return v
}

func TestEventsOfTheFutureSurvive(t *testing.T) {
	const raw = `{"id":"evt_1","type":"server.new","occurredAt":"2026-12-28T12:00:00Z","recordedAt":"2026-12-28T12:00:00Z","projectId":"p","server":{"id":"s","label":"L","name":"N"},"data":{"a":[1,2]}}`
	var e Event
	if err := json.Unmarshal([]byte(raw), &e); err != nil {
		t.Fatal(err)
	}
	equal(t, "written again", toJSON(e), raw)
	// Not even when a type we know gets data we do not.
	if err := json.Unmarshal([]byte(`{"type":"server.offline","data":{"reason":5}}`), &e); err != nil {
		t.Fatal(err)
	}
	if _, ok := e.Data.(Unknown); !ok {
		t.Fatalf("%+v", e)
	}
	if err := json.Unmarshal([]byte(`{"type":"server.other"}`), &e); err != nil || toJSON(e) == "" {
		t.Fatal(err)
	}
}
