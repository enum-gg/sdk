// Prints what happened since the last time you ran it, and stops. For a daily
// report, or for code that a schedule starts, such as cron or GitHub Actions.
package main

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"net/http"
	"net/url"
	"os"
	"time"
)

const lastRun = "last-run.txt"

var (
	api    = cmp.Or(os.Getenv("ENUM_URL"), "https://api.enum.gg")
	client = &http.Client{Timeout: 30 * time.Second}
)

type Page struct {
	Events []struct {
		Type       string
		OccurredAt time.Time
		Server     struct{ ID, Label, Name *string }
	}
	Cursor  string
	HasMore bool
}

var errTooOld = errors.New("the last run was over 7 days ago")

func events(after string) (*Page, error) {
	path := "/v1/events"
	if after != "" {
		path += "?after=" + url.QueryEscape(after)
	}
	req, err := http.NewRequest("GET", api+path, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+os.Getenv("ENUM_KEY"))
	res, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	switch res.StatusCode {
	case http.StatusOK:
		var page Page
		return &page, json.NewDecoder(res.Body).Decode(&page)
	case http.StatusGone:
		return nil, errTooOld
	default:
		return nil, fmt.Errorf("Enum answered %s", res.Status)
	}
}

// save replaces the file in one step, so a crash never leaves half an id in it.
func save(cursor string) error {
	if err := os.WriteFile(lastRun+".new", []byte(cursor), 0o600); err != nil {
		return err
	}
	return os.Rename(lastRun+".new", lastRun)
}

func main() {
	// Where the last run stopped. The first run has none, so it only learns where
	// now is.
	saved, err := os.ReadFile(lastRun)
	if errors.Is(err, fs.ErrNotExist) {
		fmt.Println("First run. The next one shows what happened in between.")
	} else if err != nil {
		log.Fatal(err)
	}
	after := string(saved)

	// One page has up to 100 events. HasMore says whether to ask again.
	for more := true; more; {
		page, err := events(after)
		if errors.Is(err, errTooOld) {
			// We keep 7 days. After a longer break, start again from now.
			fmt.Println("The last run was over 7 days ago. Starting again from now.")
			after = ""
			continue
		}
		if err != nil {
			log.Fatal(err)
		}
		for _, event := range page.Events {
			when := event.OccurredAt.Format("2006-01-02 15:04")
			name := *cmp.Or(event.Server.Label, event.Server.Name, event.Server.ID)
			fmt.Printf("%s %s: %s\n", when, event.Type, name)
		}
		after, more = page.Cursor, page.HasMore
	}

	// Save after the work. If something fails halfway, the next run shows it again.
	if err := save(after); err != nil {
		log.Fatal(err)
	}
}
