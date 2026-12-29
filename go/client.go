package enum

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"time"

	"github.com/coder/websocket"
)

const (
	version = "0.7.0"

	callTimeout = time.Minute // adding a server waits for it to answer
	callTries   = 3
	longestWait = 30 * time.Second // past it the caller should decide

	// The library stops at 32 KB, and a message may grow within v1.
	maxMessage = 16 << 20
)

// Options are the settings of a Client. The zero value is fine when ENUM_KEY is
// set.
type Options struct {
	// Key is a project key from https://enum.gg/console/developers. Empty, it is
	// read from ENUM_KEY. It is a secret.
	Key string
	// BaseURL is where the API is. Empty, it is ENUM_URL, or else
	// https://api.enum.gg.
	BaseURL string
}

// Client calls the API. It is safe to use from several goroutines, and one is
// enough for a program.
type Client struct {
	base string
	http *http.Client
	// A function and not a string, so that printing the client does not print
	// the key.
	sign func(http.Header)
}

// NewClient makes a client. It fails when there is no key, or when the address
// would send the key in the clear. It does not call the API.
func NewClient(opts Options) (*Client, error) {
	key := cmp.Or(opts.Key, os.Getenv("ENUM_KEY"))
	if key == "" {
		return nil, errors.New("enum: no API key. Set ENUM_KEY, or pass one in Options.Key")
	}
	base, err := url.Parse(cmp.Or(opts.BaseURL, os.Getenv("ENUM_URL"), "https://api.enum.gg"))
	if err != nil {
		return nil, fmt.Errorf("enum: the base URL is not a web address: %w", err)
	}
	local := slices.Contains([]string{"localhost", "127.0.0.1", "::1"}, base.Hostname())
	if base.Host == "" || base.Scheme != "https" && (base.Scheme != "http" || !local) {
		return nil, errors.New("enum: the base URL must start with https://, or your key would be sent in the clear")
	}
	return &Client{
		base: base.Scheme + "://" + base.Host,
		http: &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error {
			return errors.New("the Enum API does not redirect")
		}},
		sign: func(h http.Header) {
			h.Set("Authorization", "Bearer "+key)
			h.Set("User-Agent", "enum-sdk-go/"+version)
		},
	}, nil
}

// Servers is every server in the project with its state now. To follow them,
// use a Stream with TrackServers, which reads them once and then changes them
// with events.
func (c *Client) Servers(ctx context.Context) ([]Server, error) {
	var all []Server
	for query := "?limit=200"; ; {
		var page struct {
			Servers    []Server
			NextCursor string
		}
		if err := c.call(ctx, http.MethodGet, "/v1/servers"+query, nil, &page); err != nil {
			return nil, err
		}
		all = append(all, page.Servers...)
		if page.NextCursor == "" {
			return all, nil
		}
		query = "?limit=200&cursor=" + url.QueryEscape(page.NextCursor)
	}
}

// Server is one server with its state now.
func (c *Client) Server(ctx context.Context, id string) (Server, error) {
	var server Server
	err := c.call(ctx, http.MethodGet, serverPath(id), nil, &server)
	return server, err
}

// AddServer adds a server by the address players join. label is your own name
// for it, or "". It waits for the server to answer, which can take half a
// minute, and fails with the code "no_answer" when it does not. Adding a server
// twice is safe, and a new label replaces the old one.
func (c *Client) AddServer(ctx context.Context, address, label string) (Server, error) {
	body := struct {
		Address string `json:"address"`
		Label   string `json:"label,omitempty"`
	}{address, label}
	var server Server
	err := c.call(ctx, http.MethodPost, "/v1/servers", body, &server)
	return server, err
}

// RemoveServer takes a server out of the project. Its events stop at once.
func (c *Client) RemoveServer(ctx context.Context, id string) error {
	return c.call(ctx, http.MethodDelete, serverPath(id), nil, nil)
}

// Uptime is how much of the time a server was online.
func (c *Client) Uptime(ctx context.Context, id string) (Uptime, error) {
	var uptime Uptime
	err := c.call(ctx, http.MethodGet, serverPath(id)+"/uptime", nil, &uptime)
	return uptime, err
}

// Players is who is on a server now. Do not call it in a loop: a Stream with
// TrackPlayers reads it once and then changes it with events.
func (c *Client) Players(ctx context.Context, id string) (PlayerList, error) {
	var list PlayerList
	err := c.call(ctx, http.MethodGet, serverPath(id)+"/players", nil, &list)
	return list, err
}

// PastEvents is up to limit events after an id you have, oldest first. They go
// back 7 days. Without after you get no events, only a cursor for now. A limit
// of 0 means 100, and the most is 500. For events as they happen, use a Stream.
func (c *Client) PastEvents(ctx context.Context, after string, limit int) (EventPage, error) {
	query := url.Values{}
	if after != "" {
		query.Set("after", after)
	}
	if limit != 0 {
		query.Set("limit", strconv.Itoa(limit))
	}
	var page EventPage
	err := c.call(ctx, http.MethodGet, "/v1/events?"+query.Encode(), nil, &page)
	return page, err
}

func serverPath(id string) string { return "/v1/servers/" + url.PathEscape(id) }

// call tries a few times where that helps. When ctx ends it returns the error of
// ctx.
func (c *Client) call(ctx context.Context, method, path string, body, into any) error {
	var payload []byte
	if body != nil {
		var err error
		if payload, err = json.Marshal(body); err != nil {
			return err
		}
	}
	for try := 1; ; try++ {
		e := c.callOnce(ctx, method, path, payload, into)
		if e == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// A 429 did nothing, so even a write may be sent again. Any other write
		// could do its work twice.
		again := e.Status == http.StatusTooManyRequests ||
			method == http.MethodGet && (e.Status == 0 || e.Status >= 500)
		if !again || try == callTries || e.RetryAfter > longestWait {
			return e
		}
		// Spread out, so calls refused together do not come back together.
		wait := max(e.RetryAfter, time.Duration(try)*500*time.Millisecond) + rand.N(500*time.Millisecond)
		if err := sleep(ctx, wait); err != nil {
			return err
		}
	}
}

func (c *Client) callOnce(ctx context.Context, method, path string, payload []byte, into any) *Error {
	const failed = "Could not reach the Enum API."
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, bytes.NewReader(payload))
	if err != nil {
		return unreachable(failed, err)
	}
	c.sign(req.Header)
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := c.http.Do(req)
	if err != nil {
		return unreachable(failed, err)
	}
	defer func() { _ = res.Body.Close() }()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		return unreachable(failed, err)
	}
	if res.StatusCode < 200 || res.StatusCode > 299 {
		return refusal(res.StatusCode, res.Header, body)
	}
	if into == nil {
		return nil
	}
	if err := json.Unmarshal(body, into); err != nil {
		return &Error{Status: res.StatusCode, Code: "internal", Message: "The Enum API sent an answer we cannot read.", cause: err}
	}
	return nil
}

// dial opens the event stream. The error says why when the API refused.
func (c *Client) dial(ctx context.Context, timeout time.Duration) (*websocket.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	header := http.Header{}
	c.sign(header)
	conn, res, err := websocket.Dial(ctx, c.base+"/v1/stream", &websocket.DialOptions{HTTPClient: c.http, HTTPHeader: header})
	if err == nil {
		conn.SetReadLimit(maxMessage)
		return conn, nil
	}
	if !errors.Is(err, websocket.ErrBadStatus) {
		return nil, unreachable("Could not open the event stream.", err)
	}
	body, _ := io.ReadAll(res.Body) // the library has read it already
	return nil, refusal(res.StatusCode, res.Header, body)
}

func sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
