// Receives events from an Enum webhook and checks that they are ours.
package main

import (
	"cmp"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// signed checks a request against the signing secret, which starts with whsec_.
func signed(secret string, h http.Header, body []byte) bool {
	key, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(secret, "whsec_"))
	sent, err2 := strconv.ParseInt(h.Get("webhook-timestamp"), 10, 64)
	if err != nil || err2 != nil || len(key) == 0 || time.Since(time.Unix(sent, 0)).Abs() > 5*time.Minute {
		return false // an old request may be a copy of a real one
	}
	mac := hmac.New(sha256.New, key)
	io.WriteString(mac, h.Get("webhook-id")+"."+h.Get("webhook-timestamp")+".")
	mac.Write(body)
	want := "v1," + base64.StdEncoding.EncodeToString(mac.Sum(nil))
	// Two signatures for a day after you replace the secret.
	for _, got := range strings.Fields(h.Get("webhook-signature")) {
		if hmac.Equal([]byte(got), []byte(want)) {
			return true
		}
	}
	return false
}

type Event struct {
	ID, Type string
	Server   struct{ ID, Label, Name *string }
	Data     struct{ Reason string }
}

var seen sync.Map // ids we have handled: the same event can come twice

func handle(event Event) {
	if _, again := seen.LoadOrStore(event.ID, true); again {
		return
	}
	if event.Type == "webhook.test" {
		log.Println("The test event arrived. It works.")
	}
	if s := event.Server; event.Type == "server.offline" && event.Data.Reason != "sleeping" {
		log.Println(*cmp.Or(s.Label, s.Name, s.ID), "went offline")
	}
}

func main() {
	secret := os.Getenv("ENUM_WEBHOOK_SECRET")
	if secret == "" {
		log.Fatal("Set ENUM_WEBHOOK_SECRET first")
	}
	http.HandleFunc("POST /enum", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
		if err != nil || !signed(secret, r.Header, body) {
			http.Error(w, "bad signature", http.StatusBadRequest)
			return
		}
		var event Event
		if err := json.Unmarshal(body, &event); err != nil {
			http.Error(w, "bad event", http.StatusBadRequest)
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
