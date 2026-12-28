package enum

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"
)

// Error is every failure the API reports, and a call that got no answer. Get it
// with errors.As and check Code. Message is for people and can change.
type Error struct {
	// Status is the HTTP status, or 0 when there was no answer.
	Status int
	// Code is for example "invalid_key", "no_answer" or "rate_limited".
	Code    string
	Message string
	// RetryAfter is how long to wait, or 0 when the API did not say.
	RetryAfter time.Duration

	cause error
}

func (e *Error) Error() string {
	text := "enum: " + e.Message + " (" + e.Code + ")"
	if e.cause != nil {
		text += ": " + e.cause.Error()
	}
	return text
}

// Unwrap is what went wrong underneath, such as a network error.
func (e *Error) Unwrap() error { return e.cause }

func unreachable(message string, cause error) *Error {
	return &Error{Code: "unreachable", Message: message, cause: cause}
}

// refusal reads an answer that is not a success.
func refusal(status int, header http.Header, body []byte) *Error {
	e := &Error{Status: status, Code: "internal", Message: fmt.Sprintf("The Enum API answered %d.", status)}
	var said struct{ Error, Message string }
	if json.Unmarshal(body, &said) == nil && said.Error != "" {
		e.Code, e.Message = said.Error, said.Message
	}
	if seconds, err := strconv.Atoi(header.Get("Retry-After")); err == nil && seconds > 0 {
		e.RetryAfter = time.Duration(seconds) * time.Second
	}
	return e
}
