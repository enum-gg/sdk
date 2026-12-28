package enum

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const webhookTolerance = 5 * time.Minute

// VerifyWebhook checks that a webhook came from Enum and returns its event. On
// an error, answer 400 and do nothing else. secret is the signing secret,
// whsec_..., and body is the body exactly as it arrived.
//
// The same event can arrive twice, so skip an ID you have already handled. The
// test button in the console sends an event whose Data is a WebhookTest.
func VerifyWebhook(secret string, header http.Header, body []byte) (Event, error) {
	return verifyWebhook(secret, header, body, time.Now())
}

func verifyWebhook(secret string, header http.Header, body []byte, now time.Time) (Event, error) {
	key, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(secret, "whsec_"))
	if err != nil || len(key) == 0 {
		return Event{}, errors.New("enum: that is not the signing secret of a webhook. It starts with whsec_")
	}
	id, timestamp, signatures := header.Get("webhook-id"), header.Get("webhook-timestamp"), header.Get("webhook-signature")
	if id == "" || timestamp == "" || signatures == "" {
		return Event{}, errors.New("enum: not an Enum webhook, the signature headers are missing")
	}
	seconds, err := strconv.ParseInt(timestamp, 10, 64)
	if err != nil || now.Sub(time.Unix(seconds, 0)).Abs() > webhookTolerance {
		return Event{}, errors.New("enum: webhook refused, its time is more than 5 minutes off. Check the clock of this machine")
	}
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(id + "." + timestamp + "."))
	mac.Write(body)
	if !signedWith(signatures, mac.Sum(nil)) {
		return Event{}, errors.New("enum: webhook refused, the signature does not match. Check the secret, and that the body is the raw one")
	}
	var event Event
	if err := json.Unmarshal(body, &event); err != nil {
		return Event{}, fmt.Errorf("enum: the webhook is from Enum and cannot be read: %w", err)
	}
	return event, nil
}

// signedWith looks at each signature: there are two while a secret is being
// replaced.
func signedWith(signatures string, want []byte) bool {
	for signature := range strings.FieldsSeq(signatures) {
		value, ok := strings.CutPrefix(signature, "v1,")
		if !ok {
			continue
		}
		if got, err := base64.StdEncoding.DecodeString(value); err == nil && hmac.Equal(got, want) {
			return true
		}
	}
	return false
}
