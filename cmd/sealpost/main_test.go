package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"filippo.io/age"

	"github.com/a-jay98/sealpost/internal/telegramtest"
)

func TestRun(t *testing.T) {
	tests := []struct {
		args     []string
		code     int
		contains string
	}{
		{nil, 2, "usage:"},
		{[]string{"help"}, 0, "ship"},
		{[]string{"bogus"}, 2, "unknown command"},
		{[]string{"ship"}, 2, "--job or --all"},
		{[]string{"ship", "--job", "x"}, 2, "--config"},
		{[]string{"restore"}, 2, "required"},
		{[]string{"verify"}, 2, "required"},
		{[]string{"produce", "--config", "x", "job"}, 2, "usage: sealpost produce"},
		{[]string{"serve"}, 1, "not implemented"},
	}
	for _, tc := range tests {
		var out, errb bytes.Buffer
		code := run(tc.args, &out, &errb)
		if code != tc.code {
			t.Errorf("%v: code %d, want %d", tc.args, code, tc.code)
		}
		if !strings.Contains(out.String()+errb.String(), tc.contains) {
			t.Errorf("%v: output missing %q: %s", tc.args, tc.contains, out.String()+errb.String())
		}
	}
}

func sp(t *testing.T, args ...string) (int, string) {
	t.Helper()
	var out, errb bytes.Buffer
	code := run(args, &out, &errb)
	return code, out.String() + errb.String()
}

// TestEndToEnd drives produce, ship, verify and restore through the CLI with
// the local sink, restoring both from a record and from a plain file path.
func TestEndToEnd(t *testing.T) {
	dir := t.TempDir()
	id, _ := age.GenerateX25519Identity()
	idFile := filepath.Join(dir, "key.txt")
	os.WriteFile(idFile, []byte(id.String()+"\n"), 0o600)
	cfg := filepath.Join(dir, "config.json")
	os.WriteFile(cfg, []byte(fmt.Sprintf(`{"version":1,"state_dir":"%[1]s/state","spool_dir":"%[1]s/spool",
	  "sinks":{"disk":{"type":"local","settings":{"dir":"%[1]s/offsite"}}},
	  "reporters":{"status":{"type":"status-file"}},
	  "jobs":{"app":{"recipients":["%[2]s"],"sinks":["disk"],"reporters":["status"]}}}`, dir, id.Recipient())), 0o600)

	if c, o := sp(t, "produce", "--config", cfg, "--run", "r1", "app", "--", "sh", "-c", `printf hello > "$SEALPOST_OUT/a.txt"; mkdir "$SEALPOST_OUT/d"; printf deep > "$SEALPOST_OUT/d/b"`); c != 0 {
		t.Fatal(o)
	}
	if c, o := sp(t, "ship", "--config", cfg, "--job", "app"); c != 0 || !strings.Contains(o, "shipped 1") {
		t.Fatal(c, o)
	}
	rec := filepath.Join(dir, "spool", "app", "status", "runs", "r1.json")
	for _, from := range []string{rec, filepath.Join(dir, "offsite", "app", "r1.age")} {
		if c, o := sp(t, "verify", "--sink", "local", "--set", "dir="+filepath.Join(dir, "offsite"), "--from", from); c != 0 || !strings.Contains(o, "ok:") {
			t.Fatalf("verify %s: %d %s", from, c, o)
		}
		out := filepath.Join(dir, "restored-"+filepath.Base(from))
		if c, o := sp(t, "restore", "--config", cfg, "--sink-name", "disk", "--from", from, "--identity", idFile, "--out", out); c != 0 {
			t.Fatalf("restore %s: %d %s", from, c, o)
		}
		for f, want := range map[string]string{"a.txt": "hello", "d/b": "deep"} {
			if b, _ := os.ReadFile(filepath.Join(out, f)); string(b) != want {
				t.Errorf("%s: %q", f, b)
			}
		}
		if c, _ := sp(t, "restore", "--config", cfg, "--sink-name", "disk", "--from", from, "--identity", idFile, "--out", out); c == 0 {
			t.Error("restore must refuse an existing output dir")
		}
	}

	// A wrong key fails and leaves nothing behind; tampering is detected by verify.
	other, _ := age.GenerateX25519Identity()
	os.WriteFile(filepath.Join(dir, "other.txt"), []byte(other.String()), 0o600)
	out := filepath.Join(dir, "nope")
	if c, _ := sp(t, "restore", "--config", cfg, "--sink-name", "disk", "--from", rec, "--identity", filepath.Join(dir, "other.txt"), "--out", out); c == 0 {
		t.Error("wrong identity accepted")
	}
	if _, err := os.Stat(out + ".partial"); err == nil {
		t.Error("partial output left behind")
	}
	f := filepath.Join(dir, "offsite", "app", "r1.age")
	b, _ := os.ReadFile(f)
	b[len(b)/2] ^= 1
	os.WriteFile(f, b, 0o600)
	if c, _ := sp(t, "verify", "--sink", "local", "--set", "dir="+filepath.Join(dir, "offsite"), "--from", rec); c == 0 {
		t.Error("tampering not detected")
	}
}

func TestProduceFailureAndUnknownJob(t *testing.T) {
	dir := t.TempDir()
	id, _ := age.GenerateX25519Identity()
	cfg := filepath.Join(dir, "config.json")
	os.WriteFile(cfg, []byte(fmt.Sprintf(`{"version":1,"state_dir":"%[1]s/s","spool_dir":"%[1]s/p",
	  "sinks":{"d":{"type":"local","settings":{"dir":"%[1]s/o"}}},
	  "jobs":{"app":{"recipients":["%[2]s"],"sinks":["d"]}}}`, dir, id.Recipient())), 0o600)
	if c, _ := sp(t, "produce", "--config", cfg, "nojob", "--", "true"); c != 1 {
		t.Error("unknown job")
	}
	if c, _ := sp(t, "produce", "--config", cfg, "app", "--", "false"); c != 1 {
		t.Error("failing command")
	}
	if m, _ := os.ReadDir(filepath.Join(dir, "p", "app", "ready")); len(m) != 0 {
		t.Error("failed produce must not commit")
	}
}

// TestTelegramEndToEnd ships through a fake Bot API and restores with a sink
// built from flags only, from a run record and from a message link.
func TestTelegramEndToEnd(t *testing.T) {
	fake := telegramtest.New()
	defer fake.Close()
	dir := t.TempDir()
	id, _ := age.GenerateX25519Identity()
	idFile := filepath.Join(dir, "key.txt")
	os.WriteFile(idFile, []byte(id.String()+"\n"), 0o600)
	tok := filepath.Join(dir, "token")
	os.WriteFile(tok, []byte("42:abc\n"), 0o600)
	cfg := filepath.Join(dir, "config.json")
	os.WriteFile(cfg, []byte(fmt.Sprintf(`{"version":1,"state_dir":"%[1]s/state","spool_dir":"%[1]s/spool",
	  "sinks":{"tg":{"type":"telegram","settings":{"bot_token_file":%[3]q,"chat_id":-1001234567890,"api_url":%[4]q,"part_bytes":400}}},
	  "jobs":{"app":{"recipients":["%[2]s"],"sinks":["tg"]}}}`, dir, id.Recipient(), tok, fake.URL())), 0o600)

	payload := strings.Repeat("0123456789abcdef", 200)
	if c, o := sp(t, "produce", "--config", cfg, "--run", "r1", "app", "--", "sh", "-c", fmt.Sprintf(`printf %%s %q > "$SEALPOST_OUT/big"`, payload)); c != 0 {
		t.Fatal(o)
	}
	if c, o := sp(t, "ship", "--config", cfg, "--job", "app"); c != 0 || !strings.Contains(o, "shipped 1") {
		t.Fatal(c, o)
	}
	live := fake.Live()
	if len(live) < 2 {
		t.Fatalf("expected parts and an index, got %d messages", len(live))
	}
	idx := live[len(live)-1]
	sink := []string{"--sink", "telegram", "--set", "bot_token_file=" + tok, "--set", "api_url=" + fake.URL()}
	rec := filepath.Join(dir, "state", "jobs", "app", "runs", "r1.json")
	link := fmt.Sprintf("https://t.me/c/1234567890/%d/%d", idx.ThreadID, idx.ID)
	for i, from := range []string{rec, link} {
		if c, o := sp(t, append([]string{"verify", "--from", from}, sink...)...); c != 0 || !strings.Contains(o, "ok:") {
			t.Fatalf("verify %s: %d %s", from, c, o)
		}
		out := filepath.Join(dir, fmt.Sprintf("restored%d", i))
		if c, o := sp(t, append([]string{"restore", "--from", from, "--identity", idFile, "--out", out}, sink...)...); c != 0 {
			t.Fatalf("restore %s: %d %s", from, c, o)
		}
		if b, _ := os.ReadFile(filepath.Join(out, "big")); string(b) != payload {
			t.Errorf("restored content differs (%d bytes)", len(b))
		}
	}
}
