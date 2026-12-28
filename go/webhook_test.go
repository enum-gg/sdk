package enum

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	webhookSecret = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"
	webhookBody   = `{"id":"evt_00000000a1b2d","type":"server.offline","occurredAt":"2026-12-28T11:00:00Z","data":{"reason":"unreachable"}}`
)

func signWith(secret, id, timestamp, body string) string {
	key, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(secret, "whsec_"))
	if err != nil {
		panic(err)
	}
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(id + "." + timestamp + "." + body))
	return "v1," + base64.StdEncoding.EncodeToString(mac.Sum(nil))
}

func webhookHeader(id, timestamp, signature string) http.Header {
	h := http.Header{}
	h.Set("webhook-id", id)
	h.Set("webhook-timestamp", timestamp)
	h.Set("webhook-signature", signature)
	return h
}

func TestWebhookFromTheContract(t *testing.T) {
	header := webhookHeader("evt_00000000a1b2d", "1798455600", "v1,nqVQsMALUIWripuS71ckw7eKDmG3jfeU2OsaimzQfOQ=")
	event, err := verifyWebhook("whsec_ZW51bS1leGFtcGxlLXNlY3JldC0xMjM0NTY3OA==", header, []byte(`{"type":"server.online"}`), time.Unix(1798455600+299, 0))
	if err != nil || event.Type != EventOnline {
		t.Fatal(event, err)
	}
}

func TestWebhook(t *testing.T) {
	now := strconv.FormatInt(time.Now().Unix(), 10)
	good := signWith(webhookSecret, "evt_1", now, webhookBody)
	event, err := VerifyWebhook(webhookSecret, webhookHeader("evt_1", now, good), []byte(webhookBody))
	if err != nil {
		t.Fatal(err)
	}
	if data, ok := event.Data.(Offline); !ok || data.Reason != ReasonUnreachable {
		t.Fatalf("%+v", event)
	}
	other := signWith("whsec_"+base64.StdEncoding.EncodeToString([]byte("another secret, long enough")), "evt_1", now, webhookBody)
	if _, err := VerifyWebhook(webhookSecret, webhookHeader("evt_1", now, other+" "+good), []byte(webhookBody)); err != nil {
		t.Fatal("after a secret was replaced: ", err)
	}

	old := strconv.FormatInt(time.Now().Unix()-302, 10)
	for name, c := range map[string]struct {
		secret, id, timestamp, signature, body string
	}{
		"changed body":         {webhookSecret, "evt_1", now, good, strings.Replace(webhookBody, "unreachable", "sleeping", 1)},
		"changed id":           {webhookSecret, "evt_2", now, good, webhookBody},
		"replayed later":       {webhookSecret, "evt_1", old, signWith(webhookSecret, "evt_1", old, webhookBody), webhookBody},
		"time is not a number": {webhookSecret, "evt_1", "x", signWith(webhookSecret, "evt_1", "x", webhookBody), webhookBody},
		"time overflows":       {webhookSecret, "evt_1", "-9223372036854775808", signWith(webhookSecret, "evt_1", "-9223372036854775808", webhookBody), webhookBody},
		"no signature":         {webhookSecret, "evt_1", now, "", webhookBody},
		"empty signature":      {webhookSecret, "evt_1", now, "v1,", webhookBody},
		"broken signature":     {webhookSecret, "evt_1", now, "v1,%%%", webhookBody},
		"other version":        {webhookSecret, "evt_1", now, strings.Replace(good, "v1", "v0", 1), webhookBody},
		"wrong secret":         {"whsec_" + base64.StdEncoding.EncodeToString([]byte("x")), "evt_1", now, good, webhookBody},
		"no secret":            {"", "evt_1", now, good, webhookBody},
		"not a secret":         {"enum_key", "evt_1", now, good, webhookBody},
	} {
		if _, err := VerifyWebhook(c.secret, webhookHeader(c.id, c.timestamp, c.signature), []byte(c.body)); err == nil {
			t.Error(name, " was accepted")
		}
	}

	test := `{"id":"test_1","type":"webhook.test","occurredAt":"2026-12-28T10:00:00Z","projectId":"p"}`
	event, err = VerifyWebhook(webhookSecret, webhookHeader("test_1", now, signWith(webhookSecret, "test_1", now, test)), []byte(test))
	if _, ok := event.Data.(WebhookTest); err != nil || !ok {
		t.Fatal(event, err)
	}
}
