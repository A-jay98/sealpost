package telegram

import (
	"bytes"
	"context"
	"errors"
	"io"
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

func TestSendDocumentStreamsAndRetries(t *testing.T) {
	data := []byte("some file content")
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.ContentLength <= int64(len(data)) {
			t.Errorf("Content-Length = %d", r.ContentLength)
		}
		f, h, err := r.FormFile("document")
		if err != nil {
			t.Fatal(err)
		}
		if got, _ := io.ReadAll(f); string(got) != string(data) || h.Filename != "a.age" || r.FormValue("chat_id") != "5" || r.FormValue("caption") != "hi" {
			t.Errorf("bad request: %q %q %v", got, h.Filename, r.Form)
		}
		if calls == 1 {
			w.WriteHeader(502)
			return
		}
		io.WriteString(w, `{"ok":true,"result":{"message_id":9}}`)
	}))
	defer srv.Close()
	c, err := New("T", Options{APIURL: srv.URL, Sleep: func(context.Context, time.Duration) error { return nil }})
	if err != nil {
		t.Fatal(err)
	}
	m, err := c.SendDocument(context.Background(), SendDocumentParams{ChatID: 5, Filename: "a.age", Caption: "hi", Body: bytes.NewReader(data), Size: int64(len(data))})
	if err != nil || m.MessageID != 9 || calls != 2 {
		t.Fatalf("m=%v err=%v calls=%d", m, err, calls)
	}
}

func TestDownloadFromLocalModeServer(t *testing.T) {
	c, err := New("T", Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Download(context.Background(), "/var/lib/bot/file"); err == nil || !strings.Contains(err.Error(), "by hand") {
		t.Errorf("want advice to save the file by hand, got %v", err)
	}
}

func TestLargeUploadNotResentAfterLostConnection(t *testing.T) {
	for size, want := range map[int64]int{maxResend: 5, maxResend + 1: 1} {
		calls := 0
		c, err := New("T", Options{
			HTTP: &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
				calls++
				return nil, io.ErrUnexpectedEOF
			})},
			Sleep: func(context.Context, time.Duration) error { return nil },
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.SendDocument(context.Background(), SendDocumentParams{Body: bytes.NewReader(nil), Size: size}); err == nil || calls != want {
			t.Errorf("size %d: err=%v calls=%d, want %d", size, err, calls, want)
		}
	}
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
