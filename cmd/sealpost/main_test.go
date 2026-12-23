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
		{nil, 2, "Usage:"},
		{[]string{"help"}, 0, "ship"},
		{[]string{"bogus"}, 2, "unknown command"},
		{[]string{"ship"}, 2, "--job or --all"},
		{[]string{"ship", "--job", "x"}, 2, "--config"},
		{[]string{"restore"}, 2, "required"},
		{[]string{"verify"}, 2, "required"},
		{[]string{"produce", "--config", "x", "job"}, 2, "usage: sealpost produce"},
		{[]string{"produce", "--config", "x", "job", "true"}, 2, "usage: sealpost produce"},
		{[]string{"produce", "--config", "x", "--", "job", "true"}, 2, "usage: sealpost produce"},
		{[]string{"produce", "--config", "x", "job", "--"}, 2, "usage: sealpost produce"},
		{[]string{"serve"}, 2, "--config"},
		{[]string{"ship", "--job", "", "--config", "x"}, 2, "--job or --all"},
		{[]string{"ship", "--job", "x", "--all"}, 2, "--job or --all"},
		{[]string{"ship", "--bogus"}, 2, "unknown flag"},
		{[]string{"retry", "job"}, 2, "usage: sealpost retry"},
		{[]string{"ship", "--all", "--config", "/nonexistent"}, 1, "no such file"},
		{[]string{"restore", "--help"}, 0, "--identity"},
		{[]string{"restore", "--identity", "", "x.age"}, 2, "--identity is required"},
		{[]string{""}, 2, "no command given"},
		{[]string{"--"}, 2, "no command given"},
		{[]string{"--", "ship", "--all"}, 2, "no command given"},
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

// TestRestoreFromDownload restores with the shipping host gone: only files
// saved from the chat, the identity and (optionally) the bot token are used.
func TestRestoreFromDownload(t *testing.T) {
	fake := telegramtest.New()
	defer fake.Close()
	dir := t.TempDir()
	id, _ := age.GenerateX25519Identity()
	tok := filepath.Join(dir, "token")
	os.WriteFile(tok, []byte("42:abc\n"), 0o600)
	cfg := filepath.Join(dir, "config.json")
	// A positive chat id: a private chat with the bot has no message links.
	os.WriteFile(cfg, []byte(fmt.Sprintf(`{"version":1,"state_dir":"%[1]s/state","spool_dir":"%[1]s/spool",
	  "sinks":{"tg":{"type":"telegram","settings":{"bot_token_file":%[3]q,"chat_id":4242,"api_url":%[4]q,"part_bytes":400}}},
	  "jobs":{"app":{"recipients":["%[2]s"],"sinks":["tg"]}}}`, dir, id.Recipient(), tok, fake.URL())), 0o600)
	if c, o := sp(t, "produce", "--config", cfg, "--run", "r1", "app", "--", "sh", "-c", `head -c 1000 /dev/urandom > "$SEALPOST_OUT/big"`); c != 0 {
		t.Fatal(o)
	}
	want, err := os.ReadFile(filepath.Join(dir, "spool", "app", "ready", "r1", "big"))
	if err != nil {
		t.Fatal(err)
	}
	if c, o := sp(t, "ship", "--config", cfg, "--job", "app"); c != 0 {
		t.Fatal(o)
	}
	for _, d := range []string{"state", "spool"} {
		os.RemoveAll(filepath.Join(dir, d))
	}

	idFile := filepath.Join(dir, "key.txt")
	os.WriteFile(idFile, []byte(id.String()+"\n"), 0o600)

	live := fake.Live()
	parts, index := live[:len(live)-1], live[len(live)-1]
	if len(parts) < 3 {
		t.Fatalf("want several parts, got %d", len(parts))
	}
	if !strings.Contains(index.Caption, "sealpost restore") {
		t.Errorf("caption has no restore hint: %q", index.Caption)
	}
	save := func(t *testing.T, name string, data []byte) string {
		t.Helper()
		p := filepath.Join(dir, t.Name(), name)
		os.MkdirAll(filepath.Dir(p), 0o700)
		if err := os.WriteFile(p, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	check := func(t *testing.T, args ...string) {
		t.Helper()
		t.Chdir(t.TempDir())
		if c, o := sp(t, append([]string{"verify"}, args...)...); c != 0 || !strings.Contains(o, "ok:") {
			t.Fatal(c, o)
		}
		if c, o := sp(t, append([]string{"restore", "--identity", idFile}, args...)...); c != 0 {
			t.Fatal(o)
		}
		if b, _ := os.ReadFile(filepath.Join("app-r1", "big")); !bytes.Equal(b, want) {
			t.Error("restored content differs")
		}
	}

	t.Run("files only, renamed", func(t *testing.T) {
		calls := fake.Count("getFile")
		for i, p := range parts {
			save(t, fmt.Sprintf("download (%d)", i), p.Data)
		}
		save(t, "unrelated", make([]byte, 400)) // same size as a part
		check(t, save(t, "app-r1.index (1).json", index.Data))
		if fake.Count("getFile") != calls {
			t.Error("the bot API was used")
		}
	})
	t.Run("index and token", func(t *testing.T) {
		check(t, save(t, "i.json", index.Data), "--set", "bot_token_file="+tok, "--set", "api_url="+fake.URL())
	})
	t.Run("missing and damaged parts", func(t *testing.T) {
		i := save(t, "i.json", index.Data)
		for n, p := range parts[1:] {
			b := append([]byte(nil), p.Data...)
			if n == 0 {
				b[0] ^= 1
			}
			save(t, p.Name, b)
		}
		t.Chdir(t.TempDir())
		c, o := sp(t, "restore", i, "--identity", idFile)
		if c != 1 || !strings.Contains(o, parts[0].Name) || !strings.Contains(o, parts[1].Name) || strings.Contains(o, parts[2].Name) {
			t.Error(c, o)
		}
		if e, _ := os.ReadDir("."); len(e) != 0 {
			t.Error("output left behind")
		}
	})
	t.Run("arguments", func(t *testing.T) {
		i := save(t, "i.json", index.Data)
		if c, o := sp(t, "restore", i); c != 2 || !strings.Contains(o, `"identity" not set`) {
			t.Error(c, o)
		}
		if c, _ := sp(t, "restore", "--identity", idFile, i, "other.json"); c != 2 {
			t.Error("two inputs accepted")
		}
		if c, _ := sp(t, "restore", i, "--identity", idFile, "--from", "other.json"); c != 2 {
			t.Error("positional and --from accepted")
		}
		if c, o := sp(t, "restore", save(t, "bad.json", []byte(`{"chat_id":1,"parts":[]}`)), "--identity", idFile); c != 1 || !strings.Contains(o, "telegram index") {
			t.Error(c, o)
		}
	})
}

// TestRestoreSingleFile restores a run that was sent as one document.
func TestRestoreSingleFile(t *testing.T) {
	fake := telegramtest.New()
	defer fake.Close()
	dir := t.TempDir()
	id, _ := age.GenerateX25519Identity()
	idFile, tok, cfg := filepath.Join(dir, "key.txt"), filepath.Join(dir, "token"), filepath.Join(dir, "config.json")
	os.WriteFile(idFile, []byte(id.String()+"\n"), 0o600)
	os.WriteFile(tok, []byte("42:abc\n"), 0o600)
	os.WriteFile(cfg, []byte(fmt.Sprintf(`{"version":1,"state_dir":"%[1]s/state","spool_dir":"%[1]s/spool",
	  "sinks":{"tg":{"type":"telegram","settings":{"bot_token_file":%[3]q,"chat_id":4242,"api_url":%[4]q}}},
	  "jobs":{"app":{"recipients":["%[2]s"],"sinks":["tg"]}}}`, dir, id.Recipient(), tok, fake.URL())), 0o600)
	if c, o := sp(t, "produce", "--config", cfg, "--run", "r1", "app", "--", "sh", "-c", `printf hello > "$SEALPOST_OUT/a"`); c != 0 {
		t.Fatal(o)
	}
	if c, o := sp(t, "ship", "--config", cfg, "--job", "app"); c != 0 {
		t.Fatal(o)
	}
	live := fake.Live()
	if len(live) != 1 || live[0].Name != "app-r1.age" {
		t.Fatalf("want one message, got %+v", live)
	}
	saved := filepath.Join(dir, "app-r1 (1).age")
	os.WriteFile(saved, live[0].Data, 0o600)
	rec := filepath.Join(dir, "state", "jobs", "app", "runs", "r1.json")
	for name, args := range map[string][]string{
		"saved file": {saved},
		"run record": {rec, "--sink", "telegram", "--set", "bot_token_file=" + tok, "--set", "api_url=" + fake.URL()},
	} {
		t.Run(name, func(t *testing.T) {
			t.Chdir(t.TempDir())
			if c, o := sp(t, append([]string{"verify"}, args...)...); c != 0 {
				t.Fatal(o)
			}
			restore := append([]string{"restore"}, append(args, "--identity", idFile)...)
			if c, o := sp(t, restore...); c != 0 {
				t.Fatal(o)
			}
			if b, _ := os.ReadFile("app-r1/a"); string(b) != "hello" {
				t.Errorf("restored %q", b)
			}
			if c, o := sp(t, restore...); c != 1 || !strings.Contains(o, "already exists") {
				t.Error(c, o)
			}
			if e, _ := os.ReadDir("."); len(e) != 1 {
				t.Errorf("leftovers: %v", e)
			}
		})
	}
}

func TestOutName(t *testing.T) {
	if n, err := outName("app", "r1"); n != "app-r1" || err != nil {
		t.Error(n, err)
	}
	for _, v := range [][2]string{{"", "r"}, {"a", ""}, {"../x", "r"}, {"a", "../../x"}, {"..", "r"}, {"a", `..\x`}} {
		if n, err := outName(v[0], v[1]); err == nil {
			t.Errorf("accepted %q", n)
		}
	}
}
