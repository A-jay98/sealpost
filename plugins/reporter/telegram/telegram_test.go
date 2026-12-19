package telegram

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/a-jay98/sealpost/internal/telegramtest"
	"github.com/a-jay98/sealpost/plugin"
)

const chat int64 = 4242

var t0 = time.Date(2030, 1, 2, 12, 0, 0, 0, time.UTC)

type fakeCtl struct {
	mu   sync.Mutex
	jobs []plugin.JobInfo
	runs map[string][]plugin.RunRecord
}

func (f *fakeCtl) Jobs(context.Context) ([]plugin.JobInfo, error) { return f.jobs, nil }
func (f *fakeCtl) Runs(_ context.Context, job string, limit int) ([]plugin.RunRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	r, ok := f.runs[job]
	if !ok {
		return nil, fmt.Errorf("unknown job %q", job)
	}
	if limit > 0 && len(r) > limit {
		r = r[:limit]
	}
	return r, nil
}

func rec(job, run, state string, ago time.Duration, bytes int64) plugin.RunRecord {
	c := t0.Add(-ago)
	r := plugin.RunRecord{Version: 1, Job: job, Run: run, State: state, ClaimedAt: &c}
	if state == plugin.StateSucceeded || state == plugin.StateFailed {
		r.FinishedAt = &c
	}
	if state == plugin.StateSucceeded {
		r.Seal = &plugin.SealInfo{Bytes: bytes}
	}
	if state == plugin.StateFailed {
		r.Error = plugin.Errorf(plugin.CodeSinkPut, "upload refused")
	}
	return r
}

type env struct {
	fake *telegramtest.Fake
	ctl  *fakeCtl
	dir  string
	deps plugin.Deps
}

func newEnv(t *testing.T) *env {
	f := telegramtest.New()
	t.Cleanup(f.Close)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "tok"), []byte("tok:1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	ctl := &fakeCtl{
		jobs: []plugin.JobInfo{
			{Name: "alpha", Source: "spool", Sinks: []string{"offsite"}},
			{Name: "beta", Source: "spool", Sinks: []string{"offsite"}, OptionalSinks: []string{"extra"}},
		},
		runs: map[string][]plugin.RunRecord{
			"alpha": {rec("alpha", "r2", plugin.StateSucceeded, 3*time.Hour, 1536), rec("alpha", "r1", plugin.StateFailed, 30*time.Hour, 0)},
			"beta":  {},
		},
	}
	st := filepath.Join(dir, "state")
	if err := os.MkdirAll(st, 0o700); err != nil {
		t.Fatal(err)
	}
	return &env{fake: f, ctl: ctl, dir: dir, deps: plugin.Deps{
		Secrets: plugin.SecretResolver{Dir: dir}, Clients: &plugin.ClientPool{}, State: st, Instance: "host-a", Controller: ctl,
	}}
}

func (e *env) reporter(t *testing.T, extra string) plugin.Reporter {
	t.Helper()
	cfg := fmt.Sprintf(`{"bot_token_file": %q, "chat_id": %d, "api_url": %q%s}`, filepath.Join(e.dir, "tok"), chat, e.fake.URL(), extra)
	r, err := New("chat", json.RawMessage(cfg), e.deps)
	if err != nil {
		t.Fatal(err)
	}
	rep := base(r)
	rep.now = func() time.Time { return t0 }
	return r
}

func base(r plugin.Reporter) *Reporter {
	if c, ok := r.(*controlled); ok {
		return c.Reporter
	}
	return r.(*Reporter)
}

func event(kind plugin.EventKind, r plugin.RunRecord, final bool) plugin.Event {
	return plugin.Event{Kind: kind, Instance: "host-a", Time: t0, Job: r.Job, Record: &r, Final: final}
}

func texts(f *telegramtest.Fake) []*telegramtest.Msg {
	var out []*telegramtest.Msg
	for _, m := range f.Live() {
		if m.FileID == "" {
			out = append(out, m)
		}
	}
	return out
}

func TestPinAndEditFlow(t *testing.T) {
	e := newEnv(t)
	r := e.reporter(t, "")
	ctx := context.Background()

	if err := r.Report(ctx, plugin.Event{Kind: plugin.EventInventory, Jobs: e.ctl.jobs}); err != nil {
		t.Fatal(err)
	}
	ms := texts(e.fake)
	if len(ms) != 1 || len(e.fake.Pinned) != 1 {
		t.Fatalf("want 1 message pinned once, got %d messages, pins %v", len(ms), e.fake.Pinned)
	}
	if e.fake.Topics[fmt.Sprintf("%d/Status", chat)] == 0 || ms[0].ThreadID == 0 || !ms[0].Silent {
		t.Fatalf("status message must be a silent post in the Status topic: %+v", ms[0])
	}
	for _, want := range []string{"sealpost status (host-a)", "✅ alpha: ok 3h ago, 1.5 KiB", "⚪ beta: no runs yet"} {
		if !strings.Contains(ms[0].Caption, want) {
			t.Errorf("status text missing %q:\n%s", want, ms[0].Caption)
		}
	}

	// A new run: the event is newer than what the controller sees yet.
	run := rec("beta", "b1", plugin.StateSucceeded, time.Minute, 5<<20)
	if err := r.Report(ctx, event(plugin.EventRunSucceeded, run, false)); err != nil {
		t.Fatal(err)
	}
	if e.fake.Count("sendMessage") != 1 || e.fake.Count("editMessageText") != 1 || len(e.fake.Pinned) != 1 {
		t.Fatalf("second event must edit: send=%d edit=%d pins=%v", e.fake.Count("sendMessage"), e.fake.Count("editMessageText"), e.fake.Pinned)
	}
	if got := texts(e.fake)[0].Caption; !strings.Contains(got, "✅ beta: ok 1m ago, 5.0 MiB") {
		t.Errorf("event record not rendered:\n%s", got)
	}

	// Same content again: "message is not modified" is not an error.
	if err := r.Report(ctx, event(plugin.EventRunSucceeded, run, false)); err != nil {
		t.Fatalf("not modified must be tolerated: %v", err)
	}
	if e.fake.Count("sendMessage") != 1 {
		t.Fatal("must not resend")
	}

	// A new reporter instance (another process) reuses the cached ids.
	r2 := e.reporter(t, "")
	if err := r2.Report(ctx, event(plugin.EventRunSucceeded, rec("beta", "b2", plugin.StateRetrying, 0, 0), false)); err != nil {
		t.Fatal(err)
	}
	if e.fake.Count("createForumTopic") != 1 || e.fake.Count("sendMessage") != 1 {
		t.Fatalf("ids not shared through state: topics=%d sends=%d", e.fake.Count("createForumTopic"), e.fake.Count("sendMessage"))
	}
}

func TestStatusMessageDeletedIsRecreated(t *testing.T) {
	e := newEnv(t)
	r := e.reporter(t, "")
	ctx := context.Background()
	if err := r.Report(ctx, plugin.Event{Kind: plugin.EventInventory}); err != nil {
		t.Fatal(err)
	}
	first := texts(e.fake)[0]
	first.Deleted = true // the user deleted the pinned message
	if err := r.Report(ctx, plugin.Event{Kind: plugin.EventInventory}); err != nil {
		t.Fatal(err)
	}
	if e.fake.Count("sendMessage") != 2 || len(e.fake.Pinned) != 2 || e.fake.Count("createForumTopic") != 1 {
		t.Fatalf("send=%d pins=%v topics=%d", e.fake.Count("sendMessage"), e.fake.Pinned, e.fake.Count("createForumTopic"))
	}
}

func TestConcurrentProcessesCreateOneTopic(t *testing.T) {
	e := newEnv(t)
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		r := e.reporter(t, "") // separate instances, one state dir
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := r.Report(context.Background(), plugin.Event{Kind: plugin.EventInventory}); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if e.fake.Count("createForumTopic") != 1 || e.fake.Count("sendMessage") != 1 || len(e.fake.Pinned) != 1 {
		t.Fatalf("topics=%d sends=%d pins=%v", e.fake.Count("createForumTopic"), e.fake.Count("sendMessage"), e.fake.Pinned)
	}
}

func TestFailureAndNotices(t *testing.T) {
	e := newEnv(t)
	r := e.reporter(t, "")
	ctx := context.Background()
	failed := rec("alpha", "r3", plugin.StateRetrying, time.Minute, 0)
	failed.Error = plugin.Errorf(plugin.CodeSinkPut, "boom")
	succ := rec("alpha", "r4", plugin.StateSucceeded, time.Minute, 10)

	_ = r.Report(ctx, event(plugin.EventRunFailed, failed, false))
	_ = r.Report(ctx, event(plugin.EventRunSucceeded, succ, false))
	if n := len(texts(e.fake)); n != 1 {
		t.Fatalf("notices are off by default: %d messages", n)
	}
	final := failed
	final.State = plugin.StateFailed
	_ = r.Report(ctx, event(plugin.EventRunFailed, final, true))
	ms := texts(e.fake)
	if len(ms) != 2 {
		t.Fatalf("want status + failure, got %d", len(ms))
	}
	n := ms[1]
	if n.Silent || !strings.Contains(n.Caption, "❌ alpha") || !strings.Contains(n.Caption, "boom") || n.ThreadID != ms[0].ThreadID {
		t.Fatalf("final failure must notify in the status topic: %+v", n)
	}

	e2 := newEnv(t)
	r2 := e2.reporter(t, `, "notices": true, "topics": {"alpha": 77}`)
	_ = r2.Report(ctx, event(plugin.EventRunSucceeded, succ, false))
	_ = r2.Report(ctx, event(plugin.EventRunFailed, failed, false))
	ms = texts(e2.fake)
	if len(ms) != 3 || ms[1].ThreadID != 77 || !ms[1].Silent || ms[2].ThreadID != 77 || !strings.Contains(ms[2].Caption, "will retry") {
		t.Fatalf("notices not posted silently in the job topic: %+v", ms)
	}
}

func TestSettingsValidation(t *testing.T) {
	e := newEnv(t)
	for name, extra := range map[string]string{
		"controls need users": `, "controls": {"allowed_user_ids": []}`,
		"unknown":             `, "bogus": 1`,
	} {
		cfg := fmt.Sprintf(`{"bot_token_file": %q, "chat_id": %d%s}`, filepath.Join(e.dir, "tok"), chat, extra)
		if _, err := New("c", json.RawMessage(cfg), e.deps); err == nil {
			t.Errorf("%s: want error", name)
		}
	}
	if _, err := New("c", json.RawMessage(`{"chat_id": 1}`), e.deps); err == nil {
		t.Error("missing token file must fail")
	}
	if _, ok := e.reporter(t, "").(plugin.Controls); ok {
		t.Error("controls must be off without settings.controls")
	}
	if _, ok := e.reporter(t, `, "controls": {"allowed_user_ids": [1]}`).(plugin.Controls); !ok {
		t.Error("controls expected")
	}
}

// ---- controls -----------------------------------------------------------------

func serve(t *testing.T, e *env, extra string) (stop func()) {
	t.Helper()
	r := e.reporter(t, extra).(plugin.Controls)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Serve(ctx, e.ctl) }()
	return func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Serve: %v", err)
		}
	}
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for i := 0; i < 500; i++ {
		if ok() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s", what)
}

func TestCommandsAndAuth(t *testing.T) {
	e := newEnv(t)
	stop := serve(t, e, `, "controls": {"allowed_user_ids": [7]}`)
	defer stop()

	e.fake.Inject(chat+1, 7, 0, "/jobs") // wrong chat
	e.fake.Inject(chat, 8, 0, "/jobs")   // wrong user
	e.fake.Inject(chat, 7, 0, "hello")   // not a command
	e.fake.Inject(chat, 7, 55, "/jobs")  // allowed, in a topic
	e.fake.Inject(chat, 7, 0, "/status@somebot alpha")
	e.fake.Inject(chat, 7, 0, "/status nosuch")
	e.fake.Inject(chat, 7, 0, "/status")

	waitFor(t, "replies", func() bool { return len(texts(e.fake)) == 4 })
	time.Sleep(100 * time.Millisecond) // a rejected command would have answered by now
	ms := texts(e.fake)
	if len(ms) != 4 {
		t.Fatalf("unauthorised or non-command messages got answers: %d replies", len(ms))
	}
	if ms[0].ThreadID != 55 || !strings.Contains(ms[0].Caption, "alpha: source spool, sinks offsite") || !strings.Contains(ms[0].Caption, "(optional: extra)") {
		t.Errorf("/jobs reply wrong: %+v", ms[0])
	}
	if ms[1].ThreadID != 0 || !strings.Contains(ms[1].Caption, "r2: succeeded, 1.5 KiB") || !strings.Contains(ms[1].Caption, "upload refused") {
		t.Errorf("/status alpha reply wrong: %+v", ms[1])
	}
	if !strings.HasPrefix(ms[2].Caption, "error: unknown job") {
		t.Errorf("unknown job reply: %q", ms[2].Caption)
	}
	if !strings.Contains(ms[3].Caption, "✅ alpha") || !strings.Contains(ms[3].Caption, "⚪ beta") {
		t.Errorf("/status reply: %q", ms[3].Caption)
	}
	for _, m := range ms {
		if m.ChatID != chat {
			t.Errorf("reply went to chat %d", m.ChatID)
		}
	}
}

func TestServeResumesAfterRestartWithoutReplayingCommands(t *testing.T) {
	e := newEnv(t)
	extra := `, "controls": {"allowed_user_ids": [7]}`
	stop := serve(t, e, extra)
	e.fake.Inject(chat, 7, 0, "/jobs")
	waitFor(t, "first reply", func() bool { return len(texts(e.fake)) == 1 })
	stop()

	stop = serve(t, e, extra)
	defer stop()
	e.fake.Inject(chat, 7, 0, "/help")
	waitFor(t, "second reply", func() bool { return len(texts(e.fake)) == 2 })
	time.Sleep(100 * time.Millisecond)
	if n := len(texts(e.fake)); n != 2 {
		t.Fatalf("an acknowledged command was replayed: %d replies", n)
	}
}
