// Lists your servers. With an address it adds that server first:
//
//	go run . your.server.address:27015
package main

import (
	"bytes"
	"cmp"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"time"
)

var api = cmp.Or(os.Getenv("ENUM_URL"), "https://api.enum.gg")

// Adding a server waits for it to answer, which can take half a minute.
var client = &http.Client{Timeout: time.Minute}

type Server struct {
	ID          string
	Label, Name *string
	Status      string                      // online, offline, sleeping or unknown
	Players     *struct{ Current, Max int } // nil unless it is online
	Map         *string
}

// Error is every answer that is not a 2xx.
type Error struct {
	Code    string `json:"error"` // for your program, such as no_answer
	Message string // for you
}

func (e *Error) Error() string { return e.Message }

func call(method, path string, body, into any) error {
	var sent bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&sent).Encode(body); err != nil {
			return err
		}
	}
	req, err := http.NewRequest(method, api+path, &sent)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+os.Getenv("ENUM_KEY"))
	req.Header.Set("Content-Type", "application/json")
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode >= 300 {
		problem := &Error{Message: res.Status}
		_ = json.NewDecoder(res.Body).Decode(problem)
		return problem
	}
	return json.NewDecoder(res.Body).Decode(into)
}

func servers() ([]Server, error) {
	var all []Server
	path := "/v1/servers"
	for {
		var page struct {
			Servers    []Server
			NextCursor *string
		}
		if err := call("GET", path, nil, &page); err != nil {
			return nil, err
		}
		all = append(all, page.Servers...)
		if page.NextCursor == nil {
			return all, nil
		}
		path = "/v1/servers?cursor=" + url.QueryEscape(*page.NextCursor)
	}
}

func main() {
	if len(os.Args) > 1 {
		var added Server
		if err := call("POST", "/v1/servers", map[string]string{"address": os.Args[1]}, &added); err != nil {
			log.Fatal(err)
		}
		fmt.Println("Added", added.ID)
	}
	all, err := servers()
	if err != nil {
		log.Fatal(err)
	}
	for _, s := range all {
		name := s.ID
		if s.Name != nil {
			name = *s.Name
		}
		if s.Label != nil {
			name = *s.Label
		}
		fmt.Print(name, ": ", s.Status)
		if s.Players != nil {
			fmt.Printf(", %d of %d players", s.Players.Current, s.Players.Max)
		}
		fmt.Println()
	}
}
