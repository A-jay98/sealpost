package telegram

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/a-jay98/sealpost/internal/telegramtest"
	"github.com/a-jay98/sealpost/plugin"
	tg "github.com/a-jay98/sealpost/plugins/internal/telegram"
)

const chat int64 = -1001234567890

type memCP struct{ b []byte }

func (m *memCP) Load(v any) (bool, error) {
	if m.b == nil {
		return false, nil
	}
	return true, json.Unmarshal(m.b, v)
}
func (m *memCP) Save(v any) (err error) { m.b, err = json.Marshal(v); return }

type env struct {
	fake  *telegramtest.Fake
	dir   string
	sleep []time.Duration
}

func newEnv(t *testing.T) *env {
	f := telegramtest.New()
	t.Cleanup(f.Close)
	return &env{fake: f, dir: t.TempDir()}
}

// sink builds a sink for a bot token; partBytes 0 means the default.
func (e *env) sink(t *testing.T, token string, partBytes int64, extra string) *Sink {
	t.Helper()
	tokFile := filepath.Join(e.dir, token+".tok")
	if err := os.WriteFile(tokFile, []byte(token+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	pool := &plugin.ClientPool{}
	cl, err := tg.New(token, tg.Options{APIURL: e.fake.URL(), Sleep: func(_ context.Context, d time.Duration) error {
		e.sleep = append(e.sleep, d)
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	pool.Get(tg.ClientKey(tokFile, e.fake.URL()), func() (any, error) { return cl, nil })
	st := filepath.Join(e.dir, "state-"+token)
	os.MkdirAll(st, 0o700)
	cfg := fmt.Sprintf(`{"bot_token_file":%q,"chat_id":%d,"api_url":%q,"part_bytes":%d%s}`, tokFile, chat, e.fake.URL(), partBytes, extra)
	s, err := New("tg", json.RawMessage(cfg), plugin.Deps{Clients: pool, State: st})
	if err != nil {
		t.Fatal(err)
	}
	return s.(*Sink)
}

func object(t *testing.T, job, run string, size int) (plugin.Object, []byte) {
	data := make([]byte, size)
	rand.Read(data)
	return plugin.Object{Job: job, Run: run, Size: int64(size), SHA256: sha256.Sum256(data), Body: bytes.NewReader(data)}, data
}

func readAll(t *testing.T, s *Sink, loc plugin.Locator) ([]byte, error) {
	t.Helper()
	rc, err := s.Open(context.Background(), loc)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	return io.ReadAll(rc)
}

func TestPutOpenMultiPart(t *testing.T) {
	e := newEnv(t)
	s := e.sink(t, "botA", 100, "")
	obj, data := object(t, "app", "r1", 250)
	obj.Summary = plugin.Summary{Job: "app", Run: "r1", Bytes: 250, SHA256: "abc", Version: "1.2.3"}
	loc, err := s.Put(context.Background(), obj, &memCP{})
	if err != nil {
		t.Fatal(err)
	}
	if got := e.fake.Count("sendDocument"); got != 4 { // 3 parts + index
		t.Fatalf("sendDocument calls = %d, want 4", got)
	}
	if got := e.fake.Count("createForumTopic"); got != 1 {
		t.Fatalf("topics created = %d", got)
	}
	msgs := e.fake.Live()
	for i, name := range []string{"app-r1.part0001of0003", "app-r1.part0002of0003", "app-r1.part0003of0003"} {
		if msgs[i].Name != name || !msgs[i].Silent || msgs[i].ChatID != chat || msgs[i].ThreadID == 0 {
			t.Errorf("part %d: %+v", i, msgs[i])
		}
	}
	idx := msgs[3]
	if idx.Name != "app-r1.index.json" || idx.Silent || !strings.Contains(idx.Caption, "app r1") || !strings.Contains(idx.Caption, "sealpost 1.2.3") {
		t.Errorf("index message: %+v", idx)
	}
	var d indexDoc
	if err := json.Unmarshal(idx.Data, &d); err != nil || d.Version != 1 || len(d.Parts) != 3 || d.TopicID != idx.ThreadID || d.Sealed.Bytes != 250 {
		t.Errorf("index doc: %v %+v", err, d)
	}
	var l locData
	json.Unmarshal(loc.Data, &l)
	if loc.Type != "telegram" || l.ChatID != chat || l.IndexMessageID != idx.ID || l.IndexFileID != idx.FileID || l.TopicID != idx.ThreadID {
		t.Errorf("locator: %s", loc.Data)
	}
	got, err := readAll(t, s, loc)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("roundtrip: %v, equal=%v", err, bytes.Equal(got, data))
	}
	// A second run of the job reuses the cached topic; another job gets its own.
	obj2, _ := object(t, "app", "r2", 10)
	obj3, _ := object(t, "other", "r1", 10)
	s.Put(context.Background(), obj2, &memCP{})
	s.Put(context.Background(), obj3, &memCP{})
	if got := e.fake.Count("createForumTopic"); got != 2 {
		t.Errorf("topics created = %d, want 2", got)
	}
	// A new sink over the same state dir reads the cache.
	s2 := e.sink(t, "botA", 100, "")
	s2.Put(context.Background(), obj2, &memCP{})
	if got := e.fake.Count("createForumTopic"); got != 2 {
		t.Errorf("topic cache not reused, created = %d", got)
	}
}

func TestTopicOverride(t *testing.T) {
	e := newEnv(t)
	s := e.sink(t, "botA", 100, `,"topics":{"app":77}`)
	obj, _ := object(t, "app", "r1", 10)
	if _, err := s.Put(context.Background(), obj, &memCP{}); err != nil {
		t.Fatal(err)
	}
	if e.fake.Count("createForumTopic") != 0 || e.fake.Live()[0].ThreadID != 77 {
		t.Errorf("override not used")
	}
}

func TestResumeAfterFailure(t *testing.T) {
	e := newEnv(t)
	s := e.sink(t, "botA", 100, "")
	obj, data := object(t, "app", "r1", 450) // 5 parts
	e.fake.Hook = func(method string, n int) (int, string) {
		if method == "sendDocument" && n == 3 { // permanent failure, once
			return 400, `{"ok":false,"error_code":400,"description":"Bad Request: boom"}`
		}
		return 0, ""
	}
	cp := &memCP{}
	if _, err := s.Put(context.Background(), obj, cp); err == nil || !strings.Contains(err.Error(), "part 3/5") {
		t.Fatalf("want failure at part 3, got %v", err)
	}
	loc, err := s.Put(context.Background(), obj, cp)
	if err != nil {
		t.Fatal(err)
	}
	// 2 parts before the failure + failed call + 3 remaining parts + index.
	if got := e.fake.Count("sendDocument"); got != 2+1+3+1 {
		t.Errorf("sendDocument calls = %d", got)
	}
	if got, err := readAll(t, s, loc); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("roundtrip after resume: %v", err)
	}
	// Put on a finished checkpoint sends nothing.
	before := e.fake.Count("sendDocument")
	if _, err := s.Put(context.Background(), obj, cp); err != nil || e.fake.Count("sendDocument") != before {
		t.Errorf("finished put was not a no-op: %v", err)
	}
	// A checkpoint of a different object is discarded.
	obj2, _ := object(t, "app", "r1", 450)
	if _, err := s.Put(context.Background(), obj2, cp); err != nil || e.fake.Count("sendDocument") != before+6 {
		t.Errorf("stale checkpoint reused: %v", err)
	}
}

func TestRateLimitAndServerErrors(t *testing.T) {
	e := newEnv(t)
	s := e.sink(t, "botA", 100, "")
	obj, data := object(t, "app", "r1", 150)
	e.fake.Hook = func(method string, n int) (int, string) {
		switch {
		case method == "sendDocument" && n == 1:
			return 429, `{"ok":false,"error_code":429,"description":"Too Many Requests: retry after 7","parameters":{"retry_after":7}}`
		case method == "sendDocument" && n == 2:
			return 502, `<html>bad gateway</html>`
		}
		return 0, ""
	}
	loc, err := s.Put(context.Background(), obj, &memCP{})
	if err != nil {
		t.Fatal(err)
	}
	if len(e.sleep) != 2 || e.sleep[0] != 7*time.Second || e.sleep[1] != time.Second {
		t.Errorf("sleeps = %v", e.sleep)
	}
	if got, err := readAll(t, s, loc); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("roundtrip: %v", err)
	}
}

func TestOpenFromOtherBotRecoversByForwarding(t *testing.T) {
	e := newEnv(t)
	a := e.sink(t, "botA", 100, "")
	obj, data := object(t, "app", "r1", 250)
	loc, err := a.Put(context.Background(), obj, &memCP{})
	if err != nil {
		t.Fatal(err)
	}
	live := len(e.fake.Live())
	b := e.sink(t, "botB", 100, "") // its file_ids are useless to botA's messages
	got, err := readAll(t, b, loc)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("recovery roundtrip: %v", err)
	}
	if n := e.fake.Count("forwardMessage"); n != 4 {
		t.Errorf("forwards = %d, want index + 3 parts", n)
	}
	if n := len(e.fake.Live()); n != live {
		t.Errorf("forwarded copies left behind: %d live messages, want %d", n, live)
	}
	for _, m := range e.fake.Live() {
		if m.ThreadID != 0 && m.Owner != "botA" {
			t.Errorf("unexpected message %+v", m)
		}
	}
}

func TestRestoreFromLink(t *testing.T) {
	e := newEnv(t)
	a := e.sink(t, "botA", 100, "")
	obj, data := object(t, "app", "r1", 250)
	if _, err := a.Put(context.Background(), obj, &memCP{}); err != nil {
		t.Fatal(err)
	}
	idx := e.fake.Live()[3]
	b := e.sink(t, "botB", 100, "")
	for _, link := range []string{
		fmt.Sprintf("https://t.me/c/1234567890/%d/%d", idx.ThreadID, idx.ID),
		fmt.Sprintf("https://t.me/c/1234567890/%d", idx.ID),
		fmt.Sprintf("https://t.me/c/1234567890/%d/%d?single", idx.ThreadID, idx.ID),
	} {
		loc, err := b.ParseRef(link)
		if err != nil {
			t.Fatalf("%s: %v", link, err)
		}
		got, err := readAll(t, b, loc)
		if err != nil || !bytes.Equal(got, data) {
			t.Fatalf("%s: restore failed: %v", link, err)
		}
	}
}

func TestParseRefRejects(t *testing.T) {
	s := &Sink{}
	for _, ref := range []string{"", "https://t.me/somechannel/12", "https://t.me/c/123", "/tmp/x.age", "https://example.com/c/1/2/3"} {
		if _, err := s.ParseRef(ref); err == nil {
			t.Errorf("ParseRef(%q) should fail", ref)
		}
	}
	loc, err := s.ParseRef("https://t.me/c/42/7/9")
	var l locData
	json.Unmarshal(loc.Data, &l)
	if err != nil || l.ChatID != -10042 || l.TopicID != 7 || l.IndexMessageID != 9 {
		t.Errorf("got %+v %v", l, err)
	}
}

func TestCorruptedPartDetected(t *testing.T) {
	e := newEnv(t)
	s := e.sink(t, "botA", 100, "")
	obj, _ := object(t, "app", "r1", 250)
	loc, err := s.Put(context.Background(), obj, &memCP{})
	if err != nil {
		t.Fatal(err)
	}
	e.fake.Corrupt("app-r1.part0002of0003")
	if _, err := readAll(t, s, loc); err == nil || !strings.Contains(err.Error(), "part 2") {
		t.Fatalf("want part 2 mismatch, got %v", err)
	}
}

func TestWrongTotalDetected(t *testing.T) {
	// An index whose parts are individually valid but whose sealed sha256 is
	// wrong must fail at EOF.
	e := newEnv(t)
	s := e.sink(t, "botA", 100, "")
	obj, _ := object(t, "app", "r1", 150)
	obj.SHA256[0] ^= 1 // lies about the whole object, parts are hashed from the real bytes
	loc, err := s.Put(context.Background(), obj, &memCP{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readAll(t, s, loc); err == nil || !strings.Contains(err.Error(), "sha256") {
		t.Fatalf("want total sha256 error, got %v", err)
	}
}

func TestForwardForbidden(t *testing.T) {
	e := newEnv(t)
	a := e.sink(t, "botA", 100, "")
	obj, _ := object(t, "app", "r1", 50)
	loc, _ := a.Put(context.Background(), obj, &memCP{})
	e.fake.NoForward = true
	b := e.sink(t, "botB", 100, "")
	if _, err := readAll(t, b, loc); err == nil || !strings.Contains(err.Error(), "forwarding") {
		t.Fatalf("want forwarding error, got %v", err)
	}
}

func TestTokenNeverInErrors(t *testing.T) {
	e := newEnv(t)
	s := e.sink(t, "bot123:SECRETTOKEN", 100, "")
	e.fake.Close()
	obj, _ := object(t, "app", "r1", 50)
	_, err := s.Put(context.Background(), obj, &memCP{})
	if err == nil {
		t.Fatal("expected an error")
	}
	if strings.Contains(err.Error(), "SECRETTOKEN") {
		t.Errorf("token leaked: %v", err)
	}
}

func TestSettingsValidation(t *testing.T) {
	e := newEnv(t)
	tok := filepath.Join(e.dir, "tok")
	os.WriteFile(tok, []byte("t"), 0o600)
	deps := plugin.Deps{Clients: &plugin.ClientPool{}, State: e.dir}
	for name, cfg := range map[string]string{
		"no token":                              `{"chat_id":1}`,
		"part too big":                          fmt.Sprintf(`{"bot_token_file":%q,"part_bytes":20000001}`, tok),
		"single too big":                        fmt.Sprintf(`{"bot_token_file":%q,"api_url":"http://127.0.0.1:1","single_bytes":2000000001}`, tok),
		"single too big without a local server": fmt.Sprintf(`{"bot_token_file":%q,"single_bytes":49000001}`, tok),
		"single too big for the public server":  fmt.Sprintf(`{"bot_token_file":%q,"api_url":"https://api.telegram.org/","single_bytes":49000001}`, tok),
		"negative part":                         fmt.Sprintf(`{"bot_token_file":%q,"part_bytes":-1}`, tok),
		"unknown key":                           fmt.Sprintf(`{"bot_token_file":%q,"nope":1}`, tok),
		"missing file":                          `{"bot_token_file":"/nonexistent/tok"}`,
	} {
		if _, err := New("tg", json.RawMessage(cfg), deps); err == nil {
			t.Errorf("%s: want error", name)
		}
	}
	if _, err := New("tg", json.RawMessage(fmt.Sprintf(`{"bot_token_file":%q,"part_bytes":20000000}`, tok)), deps); err != nil {
		t.Errorf("max part_bytes rejected: %v", err)
	}
	if _, err := New("tg", json.RawMessage(fmt.Sprintf(`{"bot_token_file":%q,"api_url":"http://127.0.0.1:1","single_bytes":2000000000}`, tok)), deps); err != nil {
		t.Errorf("max single_bytes on a local server rejected: %v", err)
	}
	// Restore mode: no chat_id needed to build the sink, but storing needs it.
	s, _ := New("tg", json.RawMessage(fmt.Sprintf(`{"bot_token_file":%q}`, tok)), plugin.Deps{Clients: &plugin.ClientPool{}})
	obj, _ := object(t, "app", "r1", 5)
	if _, err := s.Put(context.Background(), obj, &memCP{}); err == nil || !strings.Contains(err.Error(), "chat_id") {
		t.Errorf("want chat_id error, got %v", err)
	}
}

func TestSingleMessage(t *testing.T) {
	e := newEnv(t)
	s := e.sink(t, "botA", 0, "")
	obj, data := object(t, "app", "r1", 25_000_000) // over a part, under the upload limit
	cp := &memCP{}
	loc, err := s.Put(context.Background(), obj, cp)
	if err != nil {
		t.Fatal(err)
	}
	live := e.fake.Live()
	if len(live) != 1 || live[0].Name != "app-r1.age" || live[0].Silent || !bytes.Equal(live[0].Data, data) || !strings.Contains(live[0].Caption, "sealpost restore") {
		t.Fatalf("want one captioned document, got %d messages", len(live))
	}
	if again, err := s.Put(context.Background(), obj, cp); err != nil || string(again.Data) != string(loc.Data) || len(e.fake.Live()) != 1 {
		t.Errorf("finished put was not a no-op: %v", err)
	}
	// The bot could send it but cannot fetch it back.
	if _, err := readAll(t, s, loc); err == nil || !strings.Contains(err.Error(), "by hand") {
		t.Errorf("want advice to save the file by hand, got %v", err)
	}

	small, sdata := object(t, "app", "r2", 1000)
	if loc, err = s.Put(context.Background(), small, &memCP{}); err != nil {
		t.Fatal(err)
	}
	for _, b := range []*Sink{s, e.sink(t, "botB", 0, "")} { // file_id, then forwarding
		if got, err := readAll(t, b, loc); err != nil || !bytes.Equal(got, sdata) {
			t.Errorf("roundtrip: %v", err)
		}
	}

	big, bdata := object(t, "app", "r3", defaultSingleBytes+1)
	if loc, err = s.Put(context.Background(), big, &memCP{}); err != nil {
		t.Fatal(err)
	}
	if n := len(e.fake.Live()); n != 2+3+1 { // two singles, 3 parts, index
		t.Errorf("live messages = %d", n)
	}
	if got, err := readAll(t, s, loc); err != nil || !bytes.Equal(got, bdata) {
		t.Errorf("split roundtrip: %v", err)
	}
}

func TestLargeSingleOnLocalServer(t *testing.T) {
	e := newEnv(t)
	s := e.sink(t, "botA", 0, `,"single_bytes":2000000000`)
	obj, data := object(t, "app", "r1", defaultSingleBytes+1)
	if _, err := s.Put(context.Background(), obj, &memCP{}); err != nil {
		t.Fatal(err)
	}
	if live := e.fake.Live(); len(live) != 1 || !bytes.Equal(live[0].Data, data) {
		t.Fatalf("want one whole document, got %d messages", len(live))
	}
}

func TestLinkToSingleMessage(t *testing.T) {
	e := newEnv(t)
	s := e.sink(t, "botA", 0, "")
	obj, _ := object(t, "app", "r1", 1000)
	data := append([]byte(ageMagic), make([]byte, 1000)...)
	obj.Body, obj.Size, obj.SHA256 = bytes.NewReader(data), int64(len(data)), sha256.Sum256(data)
	if _, err := s.Put(context.Background(), obj, &memCP{}); err != nil {
		t.Fatal(err)
	}
	loc, err := s.ParseRef(fmt.Sprintf("https://t.me/c/1234567890/%d", e.fake.Live()[0].ID))
	if err != nil {
		t.Fatal(err)
	}
	if got, err := readAll(t, s, loc); err != nil || !bytes.Equal(got, data) {
		t.Errorf("restore from link: %v", err)
	}
}
