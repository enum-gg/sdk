// Prints what happened since the last time you ran it, and stops. For a daily
// report, or for code that a schedule starts, such as cron or GitHub Actions.
package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log"

	enum "github.com/enum-gg/sdk/go"
)

func main() {
	ctx := context.Background()
	client, err := enum.NewClient(enum.Options{})
	if err != nil {
		log.Fatal(err)
	}

	// Where the last run stopped. The first run has none, so it only learns where
	// now is.
	lastRun := enum.FileCursor("last-run.txt")
	after, err := lastRun.Load(ctx)
	if err != nil {
		log.Fatal(err)
	}
	if after == "" {
		fmt.Println("First run. The next one shows what happened in between.")
	}

	// One page has up to 100 events. HasMore says whether to ask again.
	for more := true; more; {
		page, err := client.PastEvents(ctx, after, 100)
		refused, ok := errors.AsType[*enum.Error](err)
		if ok && refused.Code == "cursor_expired" {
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
			name := cmp.Or(event.Server.Label, event.Server.Name, event.Server.ID)
			fmt.Printf("%s %s: %s\n", when, event.Type, name)
		}
		after, more = page.Cursor, page.HasMore
	}

	// Save after the work. If something fails halfway, the next run shows it again.
	if err := lastRun.Save(ctx, after); err != nil {
		log.Fatal(err)
	}
}
