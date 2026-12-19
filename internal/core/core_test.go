package core_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"filippo.io/age"
	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/a-jay98/sealpost/internal/config"
	"github.com/a-jay98/sealpost/internal/core"
	"github.com/a-jay98/sealpost/internal/seal"
	"github.com/a-jay98/sealpost/plugin"
	"github.com/a-jay98/sealpost/plugins/sink/memory"

	_ "github.com/a-jay98/sealpost/plugins/reporter/statusfile"
	_ "github.com/a-jay98/sealpost/plugins/source/spool"
)

var update = flag.Bool("update", false, "rewrite golden files")

type env struct {
	t    *testing.T
	dir  string
	id   *age.X25519Identity
	now  time.Time
	cfg  *config.Config
	core *core.Core
}

// newEnv builds a core with one job "app", a memory sink (settings sinkSet)
// and the status-file reporter.
func newEnv(t *testing.T, sinkSet string, retry string) *env {
	t.Helper()
	id, err := age.GenerateX25519Identity()
	if err != nil {
		t.Fatal(err)
	}
	e := &env{t: t, dir: t.TempDir(), id: id, now: time.Date(2026, 12, 18, 7, 0, 0, 0, time.UTC)}
	memory.Reset()
	raw := fmt.Sprintf(`{"version":1,"instance":"test","state_dir":%q,"spool_dir":%q,
	 "sinks":{"mem":{"type":"memory","settings":%s}},
	 "reporters":{"status":{"type":"status-file"}},
	 "jobs":{"app":{"recipients":[%q],"sinks":["mem"],"reporters":["status"],"retry":%s}}}`,
		filepath.Join(e.dir, "state"), filepath.Join(e.dir, "spool"), sinkSet, id.Recipient().String(), retry)
	e.cfg, err = config.Parse([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	e.reopen()
	return e
}

func (e *env) reopen() {
	e.t.Helper()
	c, err := core.New(e.cfg, core.Options{Now: func() time.Time { return e.now }, LockTimeout: time.Second})
	if err != nil {
		e.t.Fatal(err)
	}
	e.core = c
}

func (e *env) spool(sub, run string) string {
	return filepath.Join(e.dir, "spool", "app", sub, run)
}

// produce writes a run into ready/.
func (e *env) produce(run string, files map[string]string) {
	e.t.Helper()
	d := e.spool("ready", run)
	for p, c := range files {
		fp := filepath.Join(d, p)
		if err := os.MkdirAll(filepath.Dir(fp), 0o770); err != nil {
			e.t.Fatal(err)
		}
		if err := os.WriteFile(fp, []byte(c), 0o640); err != nil {
			e.t.Fatal(err)
		}
	}
	if len(files) == 0 {
		if err := os.MkdirAll(d, 0o770); err != nil {
			e.t.Fatal(err)
		}
	}
}

func (e *env) ship() core.Summary {
	e.t.Helper()
	sum, err := e.core.Ship(context.Background(), []string{"app"})
	if err != nil {
		e.t.Fatalf("ship: %v", err)
	}
	return sum
}

func (e *env) record(run string) *plugin.RunRecord {
	e.t.Helper()
	r, err := e.core.Store().Load("app", run)
	if err != nil || r == nil {
		e.t.Fatalf("record %s: %v %v", run, r, err)
	}
	return r
}

func exists(p string) bool { _, err := os.Lstat(p); return err == nil }

// unseal restores the stored object of rec through the memory sink.
func (e *env) unseal(rec *plugin.RunRecord) map[string]string {
	e.t.Helper()
	m := memory.Instance("m")
	rc, err := m.Open(context.Background(), *rec.Sinks[0].Locator)
	if err != nil {
		e.t.Fatal(err)
	}
	defer rc.Close()
	out := e.t.TempDir()
	if _, err := seal.Unseal(rc, []age.Identity{e.id}, out); err != nil {
		e.t.Fatal(err)
	}
	got := map[string]string{}
	filepath.WalkDir(out, func(p string, d os.DirEntry, err error) error {
		if err == nil && d.Type().IsRegular() {
			b, _ := os.ReadFile(p)
			rel, _ := filepath.Rel(out, p)
			got[rel] = string(b)
		}
		return nil
	})
	return got
}

const memSink = `{"id":"m"}`
const retry3 = `{"max_attempts":3,"backoff":"1h"}`

func TestShipSucceeds(t *testing.T) {
	e := newEnv(t, memSink, retry3)
	files := map[string]string{"db.sql": "select 1;", "sub/dir/a.txt": "hello", "empty": ""}
	e.produce("r1", files)
	if s := e.ship(); s.Succeeded != 1 || s.Failed != 0 {
		t.Fatalf("summary %+v", s)
	}
	rec := e.record("r1")
	if rec.State != plugin.StateSucceeded || rec.Attempts != 0 || rec.Plain.Artifacts != 3 || rec.Seal.Format != "sealpost/v1" {
		t.Fatalf("record %+v", rec)
	}
	got := e.unseal(rec)
	if len(got) != len(files) {
		t.Fatalf("got %v", got)
	}
	for k, v := range files {
		if got[k] != v {
			t.Errorf("%s = %q, want %q", k, got[k], v)
		}
	}
	// plain run deleted, staging and checkpoints gone, status written
	for _, p := range []string{e.spool("ready", "r1"), e.spool("work", "r1"), e.core.Store().Staging("app", "r1")} {
		if exists(p) {
			t.Errorf("%s should be gone", p)
		}
	}
	if !exists(e.spool("status/runs", "r1.json")) || !exists(e.spool("status", "latest.json")) {
		t.Error("status files missing")
	}
}

func TestEmptyRun(t *testing.T) {
	e := newEnv(t, memSink, retry3)
	e.produce("empty", nil)
	if s := e.ship(); s.Succeeded != 1 {
		t.Fatalf("%+v", s)
	}
	if got := e.unseal(e.record("empty")); len(got) != 0 {
		t.Fatalf("got %v", got)
	}
}

func TestFlakySinkResumesParts(t *testing.T) {
	// 5 KiB incompressible-ish payload, 1 KiB parts => several parts; the first
	// Put fails before part 3.
	e := newEnv(t, `{"id":"m","part_size":1024,"fail_at_part":3,"fail_puts":1}`, retry3)
	var sb strings.Builder
	for i := 0; sb.Len() < 20000; i++ {
		fmt.Fprintf(&sb, "%x", i*2654435761)
	}
	e.produce("r1", map[string]string{"big": sb.String()})
	if s := e.ship(); s.Retrying != 1 || s.Succeeded != 0 {
		t.Fatalf("first ship: %+v", s)
	}
	rec := e.record("r1")
	if rec.State != plugin.StateRetrying || rec.Attempts != 1 || rec.NextAttemptAt == nil || rec.Error.Code != plugin.CodeSinkPut || rec.Error.Sink != "mem" {
		t.Fatalf("record %+v err=%+v", rec, rec.Error)
	}
	if !exists(e.spool("work", "r1")) || !exists(e.core.Store().Staging("app", "r1")) {
		t.Fatal("run and staged object must survive")
	}
	// Not due yet: nothing happens.
	if s := e.ship(); s != (core.Summary{}) {
		t.Fatalf("not due: %+v", s)
	}
	e.now = e.now.Add(61 * time.Minute)
	e.reopen() // a fresh process
	before := memory.Instance("m").PartWrites
	if s := e.ship(); s.Succeeded != 1 {
		t.Fatalf("second ship: %+v", s)
	}
	rec = e.record("r1")
	m := memory.Instance("m")
	total := int((rec.Seal.Bytes + 1023) / 1024)
	if total < 4 {
		t.Fatalf("test needs >=4 parts, got %d", total)
	}
	if rec.State != plugin.StateSucceeded || rec.Attempts != 1 || rec.Error != nil {
		t.Fatalf("record %+v", rec)
	}
	if written := m.PartWrites - before; written != total-2 {
		t.Fatalf("second attempt wrote %d parts, want %d (parts 1-2 already done)", written, total-2)
	}
	if string(e.unseal(rec)["big"]) != sb.String() {
		t.Fatal("restored content differs")
	}
}

func TestFinalFailureMovesToFailed(t *testing.T) {
	e := newEnv(t, `{"id":"m","fail_always":true}`, `{"max_attempts":2,"backoff":"1m"}`)
	e.produce("r1", map[string]string{"a": "x"})
	if s := e.ship(); s.Retrying != 1 {
		t.Fatalf("%+v", s)
	}
	e.now = e.now.Add(2 * time.Minute)
	s := e.ship()
	if s.Failed != 1 {
		t.Fatalf("%+v", s)
	}
	rec := e.record("r1")
	if rec.State != plugin.StateFailed || rec.Attempts != 2 || rec.FinishedAt == nil || rec.Error.Code != plugin.CodeSinkPut {
		t.Fatalf("%+v", rec)
	}
	if !exists(e.spool("failed", "r1")) || exists(e.spool("work", "r1")) || exists(e.core.Store().Staging("app", "r1")) {
		t.Fatal("run should be in failed/ without staging")
	}
	st := mustRead(t, e.spool("status/runs", "r1.json"))
	if !strings.Contains(st, `"final": true`) || strings.Contains(st, "recipients") {
		t.Fatalf("status file: %s", st)
	}
}

func TestRetryCommandRevivesFailedRun(t *testing.T) {
	e := newEnv(t, `{"id":"m","fail_at_part":1,"fail_puts":2}`, `{"max_attempts":1,"backoff":"1m"}`)
	e.produce("r1", map[string]string{"a": "x"})
	if s := e.ship(); s.Failed != 1 {
		t.Fatalf("%+v", s)
	}
	if err := e.core.Retry(context.Background(), "app", "r1"); err != nil {
		t.Fatal(err)
	}
	rec := e.record("r1")
	if rec.State != plugin.StateRetrying || rec.Attempts != 0 || !exists(e.spool("work", "r1")) {
		t.Fatalf("%+v", rec)
	}
	// second put call is the last scripted failure; max_attempts is 1 so it fails again...
	if s := e.ship(); s.Failed != 1 {
		t.Fatalf("%+v", s)
	}
	if err := e.core.Retry(context.Background(), "app", "r1"); err != nil {
		t.Fatal(err)
	}
	if s := e.ship(); s.Succeeded != 1 {
		t.Fatalf("%+v", s)
	}
	if err := e.core.Retry(context.Background(), "app", "r1"); err == nil {
		t.Fatal("retrying a succeeded run must fail")
	}
}

func TestDuplicateRunIDIsRejected(t *testing.T) {
	e := newEnv(t, memSink, retry3)
	e.produce("r1", map[string]string{"a": "1"})
	e.ship()
	e.produce("r1", map[string]string{"a": "2"})
	s := e.ship()
	if s.Rejected != 1 || s.Succeeded != 0 {
		t.Fatalf("%+v", s)
	}
	if exists(e.spool("ready", "r1")) {
		t.Fatal("ready/ must drain")
	}
	m, _ := filepath.Glob(e.spool("failed", "r1.rejected-*"))
	if len(m) != 1 {
		t.Fatalf("failed/: %v", m)
	}
	if e.record("r1").State != plugin.StateSucceeded {
		t.Fatal("original record must be untouched")
	}
}

func TestInvalidRunsFailPermanentlyAndDrain(t *testing.T) {
	e := newEnv(t, memSink, retry3)
	e.produce("bad", map[string]string{"a": "1"})
	if err := os.Symlink("/etc/hostname", filepath.Join(e.spool("ready", "bad"), "link")); err != nil {
		t.Fatal(err)
	}
	e.produce("badmanifest", map[string]string{"a": "1", "sealpost.json": `{"version":1,"artifacts":[{"path":"../x"}]}`})
	e.produce("mismatch", map[string]string{"a": "1", "sealpost.json": `{"version":1,"artifacts":[{"path":"b"}]}`})
	e.produce("good", map[string]string{"a": "1"})
	if err := os.WriteFile(filepath.Join(e.dir, "spool", "app", "ready", "not valid"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	s := e.ship()
	if s.Failed != 3 || s.Succeeded != 1 {
		t.Fatalf("%+v", s)
	}
	for _, r := range []string{"bad", "badmanifest", "mismatch"} {
		rec := e.record(r)
		if rec.State != plugin.StateFailed || rec.Error.Code != plugin.CodeSourceInvalid || rec.Attempts != 1 {
			t.Errorf("%s: %+v %+v", r, rec, rec.Error)
		}
		if !exists(e.spool("failed", r)) {
			t.Errorf("%s not in failed/", r)
		}
	}
	if left, _ := os.ReadDir(filepath.Join(e.dir, "spool", "app", "ready")); len(left) != 0 {
		t.Fatalf("ready/ not drained: %v", left)
	}
}

func TestMaxPlainBytes(t *testing.T) {
	e := newEnv(t, memSink, retry3)
	j := e.cfg.Jobs["app"]
	j.MaxPlainBytes = 10
	e.cfg.Jobs["app"] = j
	e.reopen()
	e.produce("r1", map[string]string{"a": strings.Repeat("x", 11)})
	if s := e.ship(); s.Failed != 1 {
		t.Fatalf("%+v", s)
	}
	if c := e.record("r1").Error.Code; c != plugin.CodeTooLarge {
		t.Fatal(c)
	}
}

func TestCrashRecoveryResumesWithoutResealing(t *testing.T) {
	e := newEnv(t, memSink, retry3)
	e.produce("r1", map[string]string{"a": "x"})
	e.ship()
	// Forge a crash after sealing: run is still in work/, record says uploading,
	// the sealed object is staged, and the sink has no object yet.
	rec := e.record("r1")
	m := memory.Instance("m")
	staged := m.Objects["app/r1"]
	delete(m.Objects, "app/r1")
	if err := os.MkdirAll(e.spool("work", "r1"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(e.spool("work", "r1"), "a"), []byte("x"), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(e.core.Store().Staging("app", "r1"), staged, 0o600); err != nil {
		t.Fatal(err)
	}
	rec.State, rec.FinishedAt = plugin.StateUploading, nil
	rec.Sinks[0] = plugin.SinkResult{Name: "mem", State: plugin.SinkUploading, Required: true}
	if err := e.core.Store().Save(rec); err != nil {
		t.Fatal(err)
	}
	e.reopen()
	if s := e.ship(); s.Succeeded != 1 {
		t.Fatalf("%+v", s)
	}
	got := e.record("r1")
	if got.Attempts != 1 || got.Seal.SHA256 != rec.Seal.SHA256 {
		t.Fatalf("attempts=%d sealed again? %s vs %s", got.Attempts, got.Seal.SHA256, rec.Seal.SHA256)
	}
	if !bytes.Equal(m.Objects["app/r1"], staged) {
		t.Fatal("staged object must be reused")
	}
}

var timeRE = regexp.MustCompile(`"(next_attempt_at|claimed_at|finished_at)": "[^"]+"`)
var shaRE = regexp.MustCompile(`"sha256": "[0-9a-f]{64}"`)

func TestRecordsMatchSchemaAndGolden(t *testing.T) {
	e := newEnv(t, memSink, retry3)
	e.produce("r1", map[string]string{"a": "x", "b/c": "yz"})
	e.ship()
	validate := func(path, schema string) []byte {
		b := []byte(mustRead(t, path))
		c := jsonschema.NewCompiler()
		sch, err := c.Compile(filepath.Join("..", "..", "docs", "schemas", schema))
		if err != nil {
			t.Fatal(err)
		}
		var v any
		if err := json.Unmarshal(b, &v); err != nil {
			t.Fatal(err)
		}
		if err := sch.Validate(v); err != nil {
			t.Fatalf("%s violates %s: %v", path, schema, err)
		}
		return b
	}
	rec := validate(filepath.Join(e.dir, "state", "jobs", "app", "runs", "r1.json"), "run-record.v1.schema.json")
	status := validate(e.spool("status/runs", "r1.json"), "run-record.v1.schema.json")
	validate(e.spool("status", "latest.json"), "run-record.v1.schema.json")
	for name, b := range map[string][]byte{"record.golden.json": rec, "status.golden.json": status} {
		s := timeRE.ReplaceAllString(string(b), `"$1": "<time>"`)
		s = shaRE.ReplaceAllString(s, `"sha256": "<sha256>"`)
		s = regexp.MustCompile(`("seal": \{\s+"format": "sealpost/v1",\s+"bytes": )\d+`).ReplaceAllString(s, "${1}<n>")
		s = regexp.MustCompile(`age1[0-9a-z]+`).ReplaceAllString(s, "<recipient>")
		g := filepath.Join("testdata", name)
		if *update {
			os.MkdirAll("testdata", 0o755)
			os.WriteFile(g, []byte(s), 0o644)
		}
		if want := mustRead(t, g); want != s {
			t.Errorf("%s differs (run with -update):\n%s", name, s)
		}
	}
}

func TestSealJSONMatchesSchema(t *testing.T) {
	e := newEnv(t, memSink, retry3)
	e.produce("r1", map[string]string{"a": "x"})
	e.ship()
	// unseal and validate sealpost/seal.json via a second pass through Unseal's result
	m := memory.Instance("m")
	rc, _ := m.Open(context.Background(), *e.record("r1").Sinks[0].Locator)
	res, err := seal.Unseal(rc, []age.Identity{e.id}, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(res.Seal)
	var v any
	json.Unmarshal(b, &v)
	// Go's regexp has no lookahead; strip that one ECMA-only pattern (the path
	// rules are enforced by plugin.ValidArtifactPath and tested there).
	var schemaDoc any
	json.Unmarshal([]byte(mustRead(t, filepath.Join("..", "..", "docs", "schemas", "seal.v1.schema.json"))), &schemaDoc)
	stripLookahead(schemaDoc)
	c := jsonschema.NewCompiler()
	if err := c.AddResource("seal.json", schemaDoc); err != nil {
		t.Fatal(err)
	}
	sch, err := c.Compile("seal.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := sch.Validate(v); err != nil {
		t.Fatal(err)
	}
}

func TestOptionalSinkFailureDoesNotFailRun(t *testing.T) {
	e := newEnv(t, memSink, retry3)
	e.cfg.Sinks["bad"] = config.Plugin{Type: "memory", Settings: json.RawMessage(`{"id":"bad","fail_always":true}`)}
	j := e.cfg.Jobs["app"]
	j.OptionalSinks = []string{"bad"}
	e.cfg.Jobs["app"] = j
	e.reopen()
	e.produce("r1", map[string]string{"a": "x"})
	if s := e.ship(); s.Succeeded != 1 {
		t.Fatalf("%+v", s)
	}
	rec := e.record("r1")
	if len(rec.Sinks) != 2 || rec.Sinks[0].State != plugin.SinkSucceeded || rec.Sinks[1].State != plugin.SinkFailed || rec.Sinks[1].Required {
		t.Fatalf("%+v", rec.Sinks)
	}
}

func TestInventoryAndControllerAndLock(t *testing.T) {
	e := newEnv(t, memSink, retry3)
	e.produce("r1", map[string]string{"a": "x"})
	e.ship()
	jobs, _ := e.core.Jobs(context.Background())
	if len(jobs) != 1 || jobs[0].Name != "app" || jobs[0].Sinks[0] != "mem" {
		t.Fatalf("%+v", jobs)
	}
	runs, err := e.core.Runs(context.Background(), "app", 10)
	if err != nil || len(runs) != 1 {
		t.Fatalf("%v %v", runs, err)
	}
	// A held lock makes a second shipper time out instead of skipping silently.
	unlock, err := e.core.Store().Lock(context.Background(), "app", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	if _, err := e.core.Ship(context.Background(), []string{"app"}); err == nil || !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("want lock timeout, got %v", err)
	}
}

func mustRead(t *testing.T, p string) string {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func stripLookahead(v any) {
	switch x := v.(type) {
	case map[string]any:
		if p, ok := x["pattern"].(string); ok && strings.Contains(p, "(?!") {
			delete(x, "pattern")
		}
		for _, c := range x {
			stripLookahead(c)
		}
	case []any:
		for _, c := range x {
			stripLookahead(c)
		}
	}
}

func TestDuplicateInReadyDoesNotKillInFlightRun(t *testing.T) {
	e := newEnv(t, `{"id":"m","fail_at_part":1,"fail_puts":1}`, retry3)
	e.produce("r1", map[string]string{"a": "orig"})
	if s := e.ship(); s.Retrying != 1 {
		t.Fatalf("%+v", s)
	}
	e.produce("r1", map[string]string{"a": "imposter"})
	e.now = e.now.Add(2 * time.Hour)
	s := e.ship()
	if s.Succeeded != 1 || s.Rejected != 1 {
		t.Fatalf("%+v", s)
	}
	if got := e.unseal(e.record("r1")); got["a"] != "orig" {
		t.Fatalf("%v", got)
	}
}

func TestUnrenameableRunStaysPendingWithoutRecord(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root bypasses permission checks")
	}
	e := newEnv(t, memSink, retry3)
	e.produce("r1", map[string]string{"a": "x"})
	d := e.spool("ready", "r1")
	os.Chmod(d, 0o500)
	defer os.Chmod(d, 0o700)
	if s := e.ship(); s.Failed != 1 {
		t.Fatalf("%+v", s)
	}
	if r, _ := e.core.Store().Load("app", "r1"); r != nil {
		t.Fatal("no record expected")
	}
	os.Chmod(d, 0o770)
	if s := e.ship(); s.Succeeded != 1 {
		t.Fatalf("after fixing permissions: %+v", s)
	}
}

type ctlReporter struct{ started chan struct{} }

var ctlErr error // set by the test before core.New

func (c *ctlReporter) Report(context.Context, plugin.Event) error { return nil }
func (c *ctlReporter) Serve(ctx context.Context, ctl plugin.Controller) error {
	if _, err := ctl.Jobs(ctx); err != nil {
		return err
	}
	close(c.started)
	if ctlErr != nil {
		return ctlErr
	}
	<-ctx.Done()
	return nil
}

var ctlStarted chan struct{}

func init() {
	plugin.RegisterReporter("test-controls", func(string, json.RawMessage, plugin.Deps) (plugin.Reporter, error) {
		return &ctlReporter{started: ctlStarted}, nil
	})
}

func serveCore(t *testing.T, reporters string) *core.Core {
	t.Helper()
	dir := t.TempDir()
	id, err := age.GenerateX25519Identity()
	if err != nil {
		t.Fatal(err)
	}
	raw := fmt.Sprintf(`{"version":1,"instance":"test","state_dir":%q,"spool_dir":%q,
	 "sinks":{"mem":{"type":"memory"}},"reporters":{%s},
	 "jobs":{"app":{"recipients":[%q],"sinks":["mem"]}}}`,
		filepath.Join(dir, "state"), filepath.Join(dir, "spool"), reporters, id.Recipient().String())
	cfg, err := config.Parse([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	c, err := core.New(cfg, core.Options{})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestServe(t *testing.T) {
	c := serveCore(t, `"status":{"type":"status-file"}`)
	if err := c.Serve(context.Background()); !errors.Is(err, core.ErrNoControls) {
		t.Fatalf("want ErrNoControls, got %v", err)
	}

	ctlStarted, ctlErr = make(chan struct{}), nil
	c = serveCore(t, `"status":{"type":"status-file"},"ctl":{"type":"test-controls"}`)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Serve(ctx) }()
	<-ctlStarted
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	ctlStarted, ctlErr = make(chan struct{}), errors.New("poll failed")
	c = serveCore(t, `"ctl":{"type":"test-controls"}`)
	if err := c.Serve(context.Background()); err == nil || !strings.Contains(err.Error(), "poll failed") {
		t.Fatalf("reporter error must surface: %v", err)
	}
}
