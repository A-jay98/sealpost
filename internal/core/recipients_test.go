package core_test

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"filippo.io/age"

	"github.com/a-jay98/sealpost/internal/config"
	"github.com/a-jay98/sealpost/internal/core"
	"github.com/a-jay98/sealpost/internal/seal"
	"github.com/a-jay98/sealpost/plugin"
	"github.com/a-jay98/sealpost/plugins/sink/memory"
)

// A job whose recipients come only from recipients_file, resolved as a bare
// credential name.
func newFileEnv(t *testing.T) (*env, string) {
	t.Helper()
	id, err := age.GenerateX25519Identity()
	if err != nil {
		t.Fatal(err)
	}
	e := &env{t: t, dir: t.TempDir(), id: id, now: time.Date(2026, 12, 18, 7, 0, 0, 0, time.UTC)}
	memory.Reset()
	raw := `{"version":1,"instance":"test","state_dir":"` + filepath.Join(e.dir, "state") + `","spool_dir":"` + filepath.Join(e.dir, "spool") + `",
	 "sinks":{"mem":{"type":"memory","settings":{"id":"m"}}},
	 "jobs":{"app":{"recipients_file":"recipients","sinks":["mem"],"retry":{"max_attempts":3,"backoff":"1h"}}}}`
	if e.cfg, err = config.Parse([]byte(raw)); err != nil {
		t.Fatal(err)
	}
	creds := filepath.Join(e.dir, "creds")
	if err := os.Mkdir(creds, 0o700); err != nil {
		t.Fatal(err)
	}
	e.core, err = core.New(e.cfg, core.Options{
		Now: func() time.Time { return e.now }, LockTimeout: time.Second,
		Secrets: plugin.SecretResolver{Dir: creds},
	})
	if err != nil {
		t.Fatal(err)
	}
	return e, filepath.Join(creds, "recipients")
}

func TestRecipientsFileMissingOrEmptyFailsClosed(t *testing.T) {
	for name, content := range map[string]*string{
		"missing":       nil,
		"empty":         new(string),
		"only comments": ptr("# no keys yet\n\n"),
	} {
		t.Run(name, func(t *testing.T) {
			e, file := newFileEnv(t)
			if content != nil {
				if err := os.WriteFile(file, []byte(*content), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			e.produce("r1", map[string]string{"a.txt": "secret"})
			if s := e.ship(); s.Succeeded != 0 {
				t.Fatalf("shipped without recipients: %+v", s)
			}
			rec := e.record("r1")
			if rec.State != plugin.StateRetrying || rec.Error == nil || rec.Error.Code != plugin.CodeSeal {
				t.Fatalf("record %+v", rec)
			}
			if rec.Seal != nil || exists(filepath.Join(e.dir, "state", "jobs", "app", "staging", "r1.age")) {
				t.Fatal("run was sealed")
			}
		})
	}
}

func TestRecipientsFileIsReadAtSealTime(t *testing.T) {
	e, file := newFileEnv(t)
	e.produce("r1", map[string]string{"a.txt": "secret"})
	e.ship() // no file yet: retrying

	// Hybrid post-quantum keys (age refuses to mix them with X25519 ones).
	var ids []age.Identity
	var keys []string
	for range 2 {
		pq, err := age.GenerateHybridIdentity()
		if err != nil {
			t.Fatal(err)
		}
		ids, keys = append(ids, pq), append(keys, pq.Recipient().String())
	}
	body := "# offsite keys\n" + keys[0] + "\n\n  " + keys[1] + "  \n"
	if err := os.WriteFile(file, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	e.now = e.now.Add(2 * time.Hour)
	if s := e.ship(); s.Succeeded != 1 {
		t.Fatalf("summary %+v, error %+v", s, e.record("r1").Error)
	}
	rec := e.record("r1")
	if !slices.Equal(rec.Seal.Recipients, keys) {
		t.Fatalf("recipients %v", rec.Seal.Recipients)
	}
	for _, id := range ids {
		rc, err := memory.Instance("m").Open(context.Background(), *rec.Sinks[0].Locator)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := seal.Unseal(rc, []age.Identity{id}, t.TempDir()); err != nil {
			t.Fatalf("unseal: %v", err)
		}
		rc.Close()
	}
}

func TestRecipientsFileRejectsBadLine(t *testing.T) {
	if _, err := config.ParseRecipientsFile([]byte("age1nope\n")); err == nil {
		t.Fatal("bad recipient accepted")
	}
}

func ptr(s string) *string { return &s }
