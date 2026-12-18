package telegram

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func newTest(t *testing.T, h http.HandlerFunc, sleeps *[]time.Duration) *Client {
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	c, err := New("123:TOKEN", Options{APIURL: srv.URL, Sleep: func(_ context.Context, d time.Duration) error {
		*sleeps = append(*sleeps, d)
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestBackoffAndGiveUp(t *testing.T) {
	var sleeps []time.Duration
	var n atomic.Int32
	c := newTest(t, func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		w.WriteHeader(503)
	}, &sleeps)
	err := c.DeleteMessage(context.Background(), 1, 2)
	var ae *APIError
	if !errors.As(err, &ae) || ae.Code != 503 {
		t.Fatalf("want 503 APIError, got %v", err)
	}
	if n.Load() != 5 || len(sleeps) != 4 || sleeps[0] != time.Second || sleeps[3] != 8*time.Second {
		t.Errorf("attempts=%d sleeps=%v", n.Load(), sleeps)
	}
}

func TestRetryAfterTooLongIsReturned(t *testing.T) {
	var sleeps []time.Duration
	c := newTest(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(429)
		w.Write([]byte(`{"ok":false,"error_code":429,"description":"flood","parameters":{"retry_after":3600}}`))
	}, &sleeps)
	err := c.DeleteMessage(context.Background(), 1, 2)
	var ae *APIError
	if !errors.As(err, &ae) || ae.RetryAfter != time.Hour || len(sleeps) != 0 {
		t.Fatalf("err=%v sleeps=%v", err, sleeps)
	}
}

func TestPermanentErrorNotRetried(t *testing.T) {
	var sleeps []time.Duration
	var n atomic.Int32
	c := newTest(t, func(w http.ResponseWriter, r *http.Request) {
		n.Add(1)
		w.WriteHeader(400)
		w.Write([]byte(`{"ok":false,"error_code":400,"description":"Bad Request: nope"}`))
	}, &sleeps)
	if _, err := c.GetFile(context.Background(), "x"); err == nil || n.Load() != 1 {
		t.Fatalf("err=%v attempts=%d", err, n.Load())
	}
}

func TestEditNotModifiedIsOK(t *testing.T) {
	var sleeps []time.Duration
	c := newTest(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(400)
		w.Write([]byte(`{"ok":false,"error_code":400,"description":"Bad Request: message is not modified"}`))
	}, &sleeps)
	if err := c.EditMessageText(context.Background(), 1, 2, "x"); err != nil {
		t.Fatal(err)
	}
}

func TestTokenRedacted(t *testing.T) {
	var sleeps []time.Duration
	srv := httptest.NewServer(http.NotFoundHandler())
	c, _ := New("123:TOKEN", Options{APIURL: srv.URL, Sleep: func(_ context.Context, d time.Duration) error { return nil }})
	srv.Close()
	_, err := c.GetFile(context.Background(), "x")
	if err == nil || strings.Contains(err.Error(), "TOKEN") {
		t.Fatalf("err=%v", err)
	}
	_, err = c.Download(context.Background(), "files/x")
	if err == nil || strings.Contains(err.Error(), "TOKEN") {
		t.Fatalf("download err=%v", err)
	}
	_ = sleeps
}

func TestBadAPIURL(t *testing.T) {
	if _, err := New("t", Options{APIURL: "ftp://x"}); err == nil {
		t.Error("want error")
	}
	if _, err := New("", Options{}); err == nil {
		t.Error("want error for empty token")
	}
}
