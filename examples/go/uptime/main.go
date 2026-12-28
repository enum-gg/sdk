// Shows how much of the time each of your servers was online.
package main

import (
	"cmp"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"time"
)

var (
	api    = cmp.Or(os.Getenv("ENUM_URL"), "https://api.enum.gg")
	client = &http.Client{Timeout: 30 * time.Second}
)

func get(path string, into any) error {
	req, err := http.NewRequest("GET", api+path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+os.Getenv("ENUM_KEY"))
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		// Error is for your program, Message is for you.
		var problem struct{ Error, Message string }
		if err := json.NewDecoder(res.Body).Decode(&problem); err != nil {
			return fmt.Errorf("Enum answered %s", res.Status)
		}
		return fmt.Errorf("%s (%s)", problem.Message, problem.Error)
	}
	return json.NewDecoder(res.Body).Decode(into)
}

// A figure is nil until Enum has watched the server for that whole period. Say so,
// because 0% would be wrong.
func percent(number *float64) string {
	if number == nil {
		return "not known yet"
	}
	return fmt.Sprint(*number, "%")
}

func main() {
	// One page has up to 100 servers. NextCursor is nil on the last one.
	path := "/v1/servers"
	for path != "" {
		var page struct {
			Servers    []struct{ ID, Label, Name *string }
			NextCursor *string
		}
		if err := get(path, &page); err != nil {
			log.Fatal(err)
		}
		for _, server := range page.Servers {
			var up struct{ Percent24h, Percent7d, Percent30d *float64 }
			if err := get("/v1/servers/"+*server.ID+"/uptime", &up); err != nil {
				log.Fatal(err)
			}
			fmt.Printf("%s: 24 hours %s, 7 days %s, 30 days %s\n",
				*cmp.Or(server.Label, server.Name, server.ID),
				percent(up.Percent24h), percent(up.Percent7d), percent(up.Percent30d))
		}
		path = ""
		if page.NextCursor != nil {
			path = "/v1/servers?cursor=" + url.QueryEscape(*page.NextCursor)
		}
	}
}
