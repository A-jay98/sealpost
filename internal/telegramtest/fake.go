// Package telegramtest is an in-memory fake of the parts of the Telegram Bot
// API that sealpost uses, for tests of the telegram plugins.
package telegramtest

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Msg is a stored message.
type Msg struct {
	ID       int64
	ChatID   int64
	ThreadID int64
	Name     string
	Data     []byte
	Caption  string
	Silent   bool
	Owner    string // token of the bot that holds this message's file
	FileID   string
	Deleted  bool
}

// Update is a queued incoming message (see Inject).
type update struct {
	id                      int64
	chat, user, thread, msg int64
	topic                   bool
	text                    string
}

// Fake is the fake Bot API server.
type Fake struct {
	Srv *httptest.Server

	mu     sync.Mutex
	Msgs   []*Msg
	Topics map[string]int64 // "chat/name" -> thread id
	Calls  map[string]int   // method -> count
	next   int64
	files  map[string]*Msg // file_id -> message
	ups    []update
	upID   int64

	// Pinned lists "chat/message" of pinChatMessage calls, in order.
	Pinned []string
	nfile  int

	// Hook runs before a method is handled; a non-zero status replaces the
	// reply with that status and JSON body. n counts calls of that method.
	Hook func(method string, n int) (status int, body string)
	// NoForward makes forwardMessage fail (simulates "restrict saving content").
	NoForward bool
}

// New starts a fake; call Close when done.
func New() *Fake {
	f := &Fake{Topics: map[string]int64{}, Calls: map[string]int{}, files: map[string]*Msg{}, next: 100}
	f.Srv = httptest.NewServer(http.HandlerFunc(f.serve))
	return f
}

// NewListener is like New but serves on l, for a standalone fake on a fixed
// address.
func NewListener(l net.Listener) *Fake {
	f := New()
	f.Srv.Close()
	f.Srv = &httptest.Server{Listener: l, Config: &http.Server{Handler: http.HandlerFunc(f.serve)}}
	f.Srv.Start()
	return f
}

// Inject queues an incoming text message for getUpdates. thread 0 means a
// chat without topics.
func (f *Fake) Inject(chat, user, thread int64, text string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.upID++
	f.next++
	f.ups = append(f.ups, update{id: f.upID, chat: chat, user: user, thread: thread, msg: f.next, topic: thread != 0, text: text})
}

// Close stops the server.
func (f *Fake) Close() { f.Srv.Close() }

// URL is the api_url to configure.
func (f *Fake) URL() string { return f.Srv.URL }

// Count returns how many times method was called.
func (f *Fake) Count(method string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.Calls[method]
}

// Live returns the messages that were not deleted.
func (f *Fake) Live() []*Msg {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*Msg
	for _, m := range f.Msgs {
		if !m.Deleted {
			out = append(out, m)
		}
	}
	return out
}

// Corrupt flips a byte in the stored data of the message with this file name.
func (f *Fake) Corrupt(name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, m := range f.Msgs {
		if m.Name == name {
			m.Data = append([]byte(nil), m.Data...)
			m.Data[len(m.Data)/2] ^= 0xff
		}
	}
}

func reply(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	io.WriteString(w, body)
}

func fail(w http.ResponseWriter, code int, desc string) {
	b, _ := json.Marshal(map[string]any{"ok": false, "error_code": code, "description": desc})
	reply(w, code, string(b))
}

func ok(w http.ResponseWriter, v any) {
	b, _ := json.Marshal(map[string]any{"ok": true, "result": v})
	reply(w, 200, string(b))
}

func msgJSON(m *Msg) map[string]any {
	out := map[string]any{"message_id": m.ID, "chat": map[string]any{"id": m.ChatID}}
	if m.ThreadID != 0 {
		out["message_thread_id"] = m.ThreadID
		out["is_topic_message"] = true
	}
	if m.FileID != "" {
		out["document"] = map[string]any{"file_id": m.FileID, "file_name": m.Name, "file_size": len(m.Data)}
	}
	return out
}

func (f *Fake) newFile(m *Msg, token string) {
	f.nfile++
	m.Owner = token
	m.FileID = fmt.Sprintf("%s:F%d", token, f.nfile) // only valid for its bot
	f.files[m.FileID] = m
}

// testEndpoint serves /_test/inject?chat=&user=&thread=&text= (queue an
// incoming message) and /_test/messages (live text messages as JSON).
func (f *Fake) testEndpoint(w http.ResponseWriter, r *http.Request, p string) {
	q := r.URL.Query()
	n := func(k string) int64 { v, _ := strconv.ParseInt(q.Get(k), 10, 64); return v }
	if p == "_test/inject" {
		f.Inject(n("chat"), n("user"), n("thread"), q.Get("text"))
		ok(w, true)
		return
	}
	var out []map[string]any
	for _, m := range f.Live() {
		if m.FileID == "" {
			out = append(out, map[string]any{"chat": m.ChatID, "thread": m.ThreadID, "text": m.Caption, "silent": m.Silent})
		}
	}
	f.mu.Lock()
	pinned := append([]string(nil), f.Pinned...)
	f.mu.Unlock()
	ok(w, map[string]any{"messages": out, "pinned": pinned})
}

func (f *Fake) serve(w http.ResponseWriter, r *http.Request) {
	p := strings.TrimPrefix(r.URL.Path, "/")
	if rest, found := strings.CutPrefix(p, "file/bot"); found { // file/bot<token>/files/<file_id>
		token, path, _ := strings.Cut(rest, "/")
		f.mu.Lock()
		f.Calls["download"]++
		m := f.files[strings.TrimPrefix(path, "files/")]
		f.mu.Unlock()
		if m == nil || m.Owner != token {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write(m.Data)
		return
	}
	if p == "_test/inject" || p == "_test/messages" { // helpers for the standalone fakebot
		f.testEndpoint(w, r, p)
		return
	}
	rest, found := strings.CutPrefix(p, "bot")
	if !found {
		http.NotFound(w, r)
		return
	}
	token, method, _ := strings.Cut(rest, "/")
	f.mu.Lock()
	defer f.mu.Unlock()
	f.Calls[method]++
	if f.Hook != nil {
		if st, body := f.Hook(method, f.Calls[method]); st != 0 {
			reply(w, st, body)
			return
		}
	}
	args := map[string]string{}
	var data []byte
	var fname string
	if strings.HasPrefix(r.Header.Get("Content-Type"), "multipart/") {
		if err := r.ParseMultipartForm(64 << 20); err != nil {
			fail(w, 400, "bad multipart")
			return
		}
		for k, v := range r.MultipartForm.Value {
			args[k] = v[0]
		}
		if fh := r.MultipartForm.File["document"]; len(fh) > 0 {
			fname = fh[0].Filename
			fo, _ := fh[0].Open()
			data, _ = io.ReadAll(fo)
			fo.Close()
		}
	} else {
		var m map[string]any
		_ = json.NewDecoder(r.Body).Decode(&m)
		for k, v := range m {
			if fl, isNum := v.(float64); isNum {
				args[k] = strconv.FormatInt(int64(fl), 10)
			} else {
				args[k] = fmt.Sprint(v)
			}
		}
	}
	num := func(k string) int64 { n, _ := strconv.ParseInt(args[k], 10, 64); return n }
	find := func(chat, id int64) *Msg {
		for _, m := range f.Msgs {
			if m.ChatID == chat && m.ID == id && !m.Deleted {
				return m
			}
		}
		return nil
	}
	switch method {
	case "createForumTopic":
		key := fmt.Sprintf("%d/%s", num("chat_id"), args["name"])
		f.next++
		f.Topics[key] = f.next
		ok(w, map[string]any{"message_thread_id": f.next, "name": args["name"]})
	case "sendDocument":
		f.next++
		m := &Msg{ID: f.next, ChatID: num("chat_id"), ThreadID: num("message_thread_id"), Name: fname, Data: data, Caption: args["caption"], Silent: args["disable_notification"] == "true"}
		f.newFile(m, token)
		f.Msgs = append(f.Msgs, m)
		ok(w, msgJSON(m))
	case "sendMessage":
		f.next++
		m := &Msg{ID: f.next, ChatID: num("chat_id"), ThreadID: num("message_thread_id"), Caption: args["text"], Silent: args["disable_notification"] == "true"}
		f.Msgs = append(f.Msgs, m)
		ok(w, msgJSON(m))
	case "getFile":
		m := f.files[args["file_id"]]
		if m == nil || m.Owner != token {
			fail(w, 400, "Bad Request: wrong file_id or the file is temporarily unavailable")
			return
		}
		ok(w, map[string]any{"file_id": m.FileID, "file_size": len(m.Data), "file_path": "files/" + m.FileID})
	case "forwardMessage":
		src := find(num("from_chat_id"), num("message_id"))
		if f.NoForward || src == nil {
			fail(w, 400, "Bad Request: message to forward not found")
			return
		}
		f.next++
		m := &Msg{ID: f.next, ChatID: num("chat_id"), ThreadID: num("message_thread_id"), Name: src.Name, Data: src.Data, Caption: src.Caption}
		f.newFile(m, token) // a forward gives the forwarding bot its own file_id
		f.Msgs = append(f.Msgs, m)
		ok(w, msgJSON(m))
	case "deleteMessage":
		if m := find(num("chat_id"), num("message_id")); m != nil {
			m.Deleted = true
			ok(w, true)
			return
		}
		fail(w, 400, "Bad Request: message to delete not found")
	case "editMessageText":
		m := find(num("chat_id"), num("message_id"))
		switch {
		case m == nil:
			fail(w, 400, "Bad Request: message to edit not found")
		case m.Caption == args["text"]:
			fail(w, 400, "Bad Request: message is not modified: specified new message content and reply markup are exactly the same as a current content and reply markup of the message")
		default:
			m.Caption = args["text"]
			ok(w, msgJSON(m))
		}
	case "pinChatMessage":
		f.Pinned = append(f.Pinned, fmt.Sprintf("%d/%d", num("chat_id"), num("message_id")))
		ok(w, true)
	case "getUpdates":
		off := num("offset")
		var out []any
		for _, u := range f.ups {
			if u.id >= off {
				m := map[string]any{"message_id": u.msg, "chat": map[string]any{"id": u.chat}, "from": map[string]any{"id": u.user}, "text": u.text}
				if u.topic {
					m["message_thread_id"] = u.thread
					m["is_topic_message"] = true
				}
				out = append(out, map[string]any{"update_id": u.id, "message": m})
			}
		}
		if len(out) == 0 {
			f.mu.Unlock()
			time.Sleep(20 * time.Millisecond)
			f.mu.Lock()
			ok(w, []any{})
			return
		}
		ok(w, out)
	default:
		fail(w, 404, "Not Found")
	}
}
