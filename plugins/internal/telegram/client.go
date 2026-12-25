// Package telegram is a small Telegram Bot API client shared by the telegram
// sink and reporter. It covers only the calls sealpost needs, retries 429 and
// transient failures, and never puts the bot token into an error or a log.
package telegram

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/a-jay98/sealpost/plugin"
)

// DefaultAPIURL is the public Bot API endpoint.
const DefaultAPIURL = "https://api.telegram.org"

// MaxDownload is the largest file getFile serves to a bot.
const MaxDownload = 20_000_000

// Options tune a Client; the zero value is production-ready.
type Options struct {
	APIURL string       // default DefaultAPIURL
	HTTP   *http.Client // default: no overall timeout (calls use context deadlines)
	// Sleep waits between retries; tests replace it. It must honour ctx.
	Sleep func(ctx context.Context, d time.Duration) error
	// Attempts is the number of tries for transient errors (default 5).
	Attempts int
	// MaxRetryAfter is the longest 429 wait the client accepts (default 5m);
	// longer waits are returned as an *APIError for the caller's own retry.
	MaxRetryAfter time.Duration
}

// Client talks to one bot.
type Client struct {
	token string
	base  string
	opt   Options
}

// New returns a client for token.
func New(token string, o Options) (*Client, error) {
	if token == "" {
		return nil, errors.New("telegram: empty bot token")
	}
	if o.APIURL == "" {
		o.APIURL = DefaultAPIURL
	}
	u, err := url.Parse(o.APIURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("telegram: bad api_url %q", o.APIURL)
	}
	if o.HTTP == nil {
		o.HTTP = &http.Client{}
	}
	if o.Sleep == nil {
		o.Sleep = sleepCtx
	}
	if o.Attempts <= 0 {
		o.Attempts = 5
	}
	if o.MaxRetryAfter <= 0 {
		o.MaxRetryAfter = 5 * time.Minute
	}
	return &Client{token: token, base: strings.TrimRight(o.APIURL, "/"), opt: o}, nil
}

// ClientKey is the shared-client pool key for a token file and API URL.
func ClientKey(tokenPath, apiURL string) string {
	if apiURL == "" {
		apiURL = DefaultAPIURL
	}
	return "telegram:" + tokenPath + "|" + apiURL
}

// Shared returns the pooled client for a token file setting, creating it once.
// Sink and reporter that use the same token file share one client.
func Shared(d plugin.Deps, tokenFileSetting, apiURL string) (*Client, error) {
	p, err := d.Secrets.Path(tokenFileSetting)
	if err != nil {
		return nil, err
	}
	c, err := d.Clients.Get(ClientKey(p, apiURL), func() (any, error) {
		tok, err := d.Secrets.ReadFile(tokenFileSetting)
		if err != nil {
			return nil, fmt.Errorf("read bot token: %w", err)
		}
		return New(string(tok), Options{APIURL: apiURL})
	})
	if err != nil {
		return nil, err
	}
	return c.(*Client), nil
}

// APIError is an error reply from the Bot API.
type APIError struct {
	Method      string
	Code        int
	Description string
	RetryAfter  time.Duration
}

func (e *APIError) Error() string {
	return fmt.Sprintf("telegram %s: %d %s", e.Method, e.Code, e.Description)
}

// Types ------------------------------------------------------------------

// Document is the file part of a message.
type Document struct {
	FileID   string `json:"file_id"`
	FileSize int64  `json:"file_size"`
	FileName string `json:"file_name"`
}

// Message is the subset of a Bot API message sealpost reads.
type Message struct {
	MessageID       int64     `json:"message_id"`
	MessageThreadID int64     `json:"message_thread_id"`
	IsTopicMessage  bool      `json:"is_topic_message"`
	Document        *Document `json:"document"`
	Text            string    `json:"text"`
	Chat            struct {
		ID int64 `json:"id"`
	} `json:"chat"`
	From *struct {
		ID int64 `json:"id"`
	} `json:"from"`
}

// Update is one getUpdates item (messages only).
type Update struct {
	UpdateID int64    `json:"update_id"`
	Message  *Message `json:"message"`
}

// File is a getFile result.
type File struct {
	FileID   string `json:"file_id"`
	FileSize int64  `json:"file_size"`
	FilePath string `json:"file_path"`
}

// SendDocumentParams is a sendDocument request.
type SendDocumentParams struct {
	ChatID   int64
	ThreadID int64 // 0: General / no topic
	Filename string
	Body     io.ReaderAt // streamed, and read again on a retry
	Size     int64
	Caption  string
	Silent   bool
}

// Calls --------------------------------------------------------------------

// SendDocument uploads a file, streaming it: a local Bot API server takes up
// to 2000 MB, too much to hold in memory.
func (c *Client) SendDocument(ctx context.Context, p SendDocumentParams) (*Message, error) {
	var buf bytes.Buffer
	w := multipart.NewWriter(&buf)
	_ = w.WriteField("chat_id", strconv.FormatInt(p.ChatID, 10))
	if p.ThreadID != 0 {
		_ = w.WriteField("message_thread_id", strconv.FormatInt(p.ThreadID, 10))
	}
	if p.Silent {
		_ = w.WriteField("disable_notification", "true")
	}
	if p.Caption != "" {
		_ = w.WriteField("caption", p.Caption)
	}
	h := textproto.MIMEHeader{}
	h.Set("Content-Disposition", fmt.Sprintf(`form-data; name="document"; filename=%q`, p.Filename))
	h.Set("Content-Type", "application/octet-stream")
	if _, err := w.CreatePart(h); err != nil {
		return nil, err
	}
	// The file goes between what is written so far and the closing boundary.
	split := buf.Len()
	if err := w.Close(); err != nil {
		return nil, err
	}
	head, tail := buf.Bytes()[:split], buf.Bytes()[split:]

	var m Message
	err := c.call(ctx, "sendDocument", uploadTimeout(p.Size), func() request {
		return request{
			body:        io.MultiReader(bytes.NewReader(head), io.NewSectionReader(p.Body, 0, p.Size), bytes.NewReader(tail)),
			size:        int64(buf.Len()) + p.Size,
			contentType: w.FormDataContentType(),
			once:        p.Size > maxResend,
		}
	}, &m)
	if err != nil {
		return nil, err
	}
	return &m, nil
}

// GetFile resolves a file_id to a download path.
func (c *Client) GetFile(ctx context.Context, fileID string) (*File, error) {
	var f File
	if err := c.callJSON(ctx, "getFile", map[string]any{"file_id": fileID}, &f); err != nil {
		return nil, err
	}
	if f.FilePath == "" {
		return nil, errors.New("telegram getFile: no file_path in reply (file too big for bots?)")
	}
	return &f, nil
}

// Download streams a file by the path getFile returned. The caller closes it.
func (c *Client) Download(ctx context.Context, filePath string) (io.ReadCloser, error) {
	if strings.HasPrefix(filePath, "/") {
		// A server in --local mode answers getFile with a path on its own disk
		// and serves no downloads.
		return nil, errors.New("telegram: a Bot API server in local mode does not serve downloads: save the files from the chat by hand, then run sealpost restore <file>")
	}
	u := c.base + "/file/bot" + c.token + "/" + filePath
	var resp *http.Response
	err := c.retry(ctx, "download", func() (time.Duration, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			return 0, c.redact(err)
		}
		r, err := c.opt.HTTP.Do(req)
		if err != nil {
			return 0, &transient{c.redact(err)}
		}
		if r.StatusCode != http.StatusOK {
			b, _ := io.ReadAll(io.LimitReader(r.Body, 1024))
			r.Body.Close()
			e := &APIError{Method: "download", Code: r.StatusCode, Description: strings.TrimSpace(string(b))}
			if r.StatusCode == 429 || r.StatusCode >= 500 {
				return retryAfterHeader(r), &transient{e}
			}
			return 0, e
		}
		resp = r
		return 0, nil
	})
	if err != nil {
		return nil, err
	}
	return resp.Body, nil
}

// ForwardMessage forwards a message; threadID 0 lands in General.
func (c *Client) ForwardMessage(ctx context.Context, chatID, threadID, fromChatID, messageID int64, silent bool) (*Message, error) {
	req := map[string]any{"chat_id": chatID, "from_chat_id": fromChatID, "message_id": messageID, "disable_notification": silent}
	if threadID != 0 {
		req["message_thread_id"] = threadID
	}
	var m Message
	if err := c.callJSON(ctx, "forwardMessage", req, &m); err != nil {
		return nil, err
	}
	return &m, nil
}

// DeleteMessage deletes a message.
func (c *Client) DeleteMessage(ctx context.Context, chatID, messageID int64) error {
	return c.callJSON(ctx, "deleteMessage", map[string]any{"chat_id": chatID, "message_id": messageID}, nil)
}

// CreateForumTopic creates a topic and returns its thread id.
func (c *Client) CreateForumTopic(ctx context.Context, chatID int64, name string) (int64, error) {
	var t struct {
		ID int64 `json:"message_thread_id"`
	}
	if err := c.callJSON(ctx, "createForumTopic", map[string]any{"chat_id": chatID, "name": name}, &t); err != nil {
		return 0, err
	}
	return t.ID, nil
}

// SendMessage posts text (no parse mode) and returns the message.
func (c *Client) SendMessage(ctx context.Context, chatID, threadID int64, text string, silent bool) (*Message, error) {
	req := map[string]any{"chat_id": chatID, "text": text, "disable_notification": silent}
	if threadID != 0 {
		req["message_thread_id"] = threadID
	}
	var m Message
	if err := c.callJSON(ctx, "sendMessage", req, &m); err != nil {
		return nil, err
	}
	return &m, nil
}

// EditMessageText replaces the text of a message. Telegram answers 400
// "message is not modified" for an identical text; that is returned as nil.
func (c *Client) EditMessageText(ctx context.Context, chatID, messageID int64, text string) error {
	err := c.callJSON(ctx, "editMessageText", map[string]any{"chat_id": chatID, "message_id": messageID, "text": text}, nil)
	var ae *APIError
	if errors.As(err, &ae) && ae.Code == 400 && strings.Contains(ae.Description, "message is not modified") {
		return nil
	}
	return err
}

// GetUpdates long-polls for new messages. offset acknowledges every update
// below it; timeout is the server-side wait.
func (c *Client) GetUpdates(ctx context.Context, offset int64, timeout time.Duration) ([]Update, error) {
	req := map[string]any{"offset": offset, "timeout": int(timeout / time.Second), "allowed_updates": []string{"message"}}
	var out []Update
	b, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	err = c.call(ctx, "getUpdates", timeout+apiTimeout, jsonRequest(b), &out)
	return out, err
}

// PinChatMessage pins a message without notifying.
func (c *Client) PinChatMessage(ctx context.Context, chatID, messageID int64) error {
	return c.callJSON(ctx, "pinChatMessage", map[string]any{"chat_id": chatID, "message_id": messageID, "disable_notification": true}, nil)
}

// Plumbing -----------------------------------------------------------------

const apiTimeout = 60 * time.Second

// maxResend is the largest upload sent again right after a lost connection.
// A local server hangs up on a slow large upload but may still post it, so
// each attempt could add another copy; those are left to the run's own retry.
const maxResend = 50_000_000

// uploadTimeout allows 15 minutes plus a second per MB.
func uploadTimeout(size int64) time.Duration {
	return 15*time.Minute + time.Duration(size/1_000_000)*time.Second
}

// request is one HTTP request body. Every attempt gets a fresh one.
type request struct {
	body        io.Reader
	size        int64
	contentType string
	once        bool // a lost connection is final, not retried
}

func jsonRequest(b []byte) func() request {
	return func() request {
		return request{body: bytes.NewReader(b), size: int64(len(b)), contentType: "application/json"}
	}
}

func (c *Client) callJSON(ctx context.Context, method string, req any, out any) error {
	b, err := json.Marshal(req)
	if err != nil {
		return err
	}
	return c.call(ctx, method, apiTimeout, jsonRequest(b), out)
}

type envelope struct {
	OK          bool            `json:"ok"`
	Result      json.RawMessage `json:"result"`
	Description string          `json:"description"`
	ErrorCode   int             `json:"error_code"`
	Parameters  struct {
		RetryAfter int `json:"retry_after"`
	} `json:"parameters"`
}

func (c *Client) call(ctx context.Context, method string, timeout time.Duration, newRequest func() request, out any) error {
	return c.retry(ctx, method, func() (time.Duration, error) {
		r := newRequest()
		cctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		req, err := http.NewRequestWithContext(cctx, http.MethodPost, c.base+"/bot"+c.token+"/"+method, r.body)
		if err != nil {
			return 0, c.redact(err)
		}
		req.ContentLength = r.size
		req.Header.Set("Content-Type", r.contentType)
		resp, err := c.opt.HTTP.Do(req)
		if err != nil {
			if r.once {
				return 0, c.redact(err)
			}
			return 0, &transient{c.redact(err)}
		}
		defer resp.Body.Close()
		raw, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
		if err != nil {
			return 0, &transient{c.redact(err)}
		}
		var env envelope
		if jerr := json.Unmarshal(raw, &env); jerr != nil {
			e := &APIError{Method: method, Code: resp.StatusCode, Description: "unparseable reply"}
			if resp.StatusCode >= 500 || resp.StatusCode == 429 {
				return retryAfterHeader(resp), &transient{e}
			}
			return 0, e
		}
		if env.OK {
			if out != nil {
				if err := json.Unmarshal(env.Result, out); err != nil {
					return 0, fmt.Errorf("telegram %s: bad result: %w", method, err)
				}
			}
			return 0, nil
		}
		code := env.ErrorCode
		if code == 0 {
			code = resp.StatusCode
		}
		e := &APIError{Method: method, Code: code, Description: env.Description}
		if env.Parameters.RetryAfter > 0 {
			e.RetryAfter = time.Duration(env.Parameters.RetryAfter) * time.Second
		}
		if code == 429 || code >= 500 {
			if e.RetryAfter == 0 {
				e.RetryAfter = retryAfterHeader(resp)
			}
			return e.RetryAfter, &transient{e}
		}
		return 0, e
	})
}

// transient marks an error worth retrying.
type transient struct{ err error }

func (t *transient) Error() string { return t.err.Error() }
func (t *transient) Unwrap() error { return t.err }

// retry runs fn up to Attempts times. fn returns a server-requested wait (0:
// use exponential backoff) with a *transient error to retry. 429 waits are
// honoured without consuming more than 3x the attempts.
func (c *Client) retry(ctx context.Context, method string, fn func() (time.Duration, error)) error {
	backoff := time.Second
	limited := 0
	for try := 1; ; try++ {
		wait, err := fn()
		if err == nil {
			return nil
		}
		var tr *transient
		if !errors.As(err, &tr) {
			return err
		}
		inner := tr.err
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var ae *APIError
		isLimit := errors.As(inner, &ae) && ae.Code == 429
		if isLimit {
			limited++
			if wait > c.opt.MaxRetryAfter || limited > 3*c.opt.Attempts {
				return inner
			}
			if wait <= 0 {
				wait = backoff
			}
			try-- // rate limits do not use up the transient-error budget
		} else {
			if try >= c.opt.Attempts {
				return inner
			}
			if wait <= 0 {
				wait = backoff
			}
			backoff = min(backoff*2, 30*time.Second)
		}
		if err := c.opt.Sleep(ctx, wait); err != nil {
			return err
		}
	}
}

func retryAfterHeader(r *http.Response) time.Duration {
	if s, err := strconv.Atoi(r.Header.Get("Retry-After")); err == nil && s > 0 {
		return time.Duration(s) * time.Second
	}
	return 0
}

// redact strips the request URL (which holds the token) from transport errors.
func (c *Client) redact(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		err = fmt.Errorf("%s: %w", ue.Op, ue.Err)
	}
	if strings.Contains(err.Error(), c.token) {
		return errors.New(strings.ReplaceAll(err.Error(), c.token, "<token>"))
	}
	return err
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
