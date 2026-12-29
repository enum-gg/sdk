// Receives events from an Enum webhook and checks that they are ours.
package main

import (
	"cmp"
	"io"
	"log"
	"net/http"
	"os"
	"sync"

	enum "github.com/enum-gg/sdk/go"
)

var seen sync.Map // ids we have handled: the same event can come twice

func handle(event enum.Event) {
	if _, again := seen.LoadOrStore(event.ID, true); again {
		return
	}
	switch data := event.Data.(type) {
	case enum.WebhookTest:
		log.Println("The test event arrived. It works.")
	case enum.Offline:
		if data.Reason != enum.ReasonSleeping { // its host stopped it, not an outage
			log.Println(cmp.Or(event.Server.Label, event.Server.Name, event.Server.ID), "went offline")
		}
	}
}

func main() {
	secret := os.Getenv("ENUM_WEBHOOK_SECRET")
	if secret == "" {
		log.Fatal("Set ENUM_WEBHOOK_SECRET first")
	}
	http.HandleFunc("POST /enum", func(w http.ResponseWriter, r *http.Request) {
		// The signature covers the exact bytes, so read them before any JSON parsing.
		// Anybody can send to this address, so not more than 1 MB.
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
		if err != nil {
			http.Error(w, "could not read the body", http.StatusBadRequest)
			return
		}
		event, err := enum.VerifyWebhook(secret, r.Header, body)
		if err != nil {
			log.Println(err)
			http.Error(w, "not from Enum", http.StatusBadRequest)
			return
		}
		// Go answers when this function returns, so the work goes on beside it.
		// Once answered it is not sent again: if you must not lose one, save it first.
		go handle(event)
		w.WriteHeader(http.StatusNoContent)
	})
	port := cmp.Or(os.Getenv("PORT"), "3000")
	log.Printf("Waiting for events on port %s, at /enum", port)
	log.Fatal(http.ListenAndServe(":"+port, nil))
}
