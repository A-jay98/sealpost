package plugin_test

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/a-jay98/sealpost/plugin"
)

func TestSecretResolver(t *testing.T) {
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "tok"), []byte("s3cret\n\n"), 0o600)
	other := filepath.Join(t.TempDir(), "plain")
	os.WriteFile(other, []byte("abc"), 0o600)
	r := plugin.SecretResolver{Dir: dir}
	for setting, want := range map[string]string{
		"tok":                          "s3cret",
		"${CREDENTIALS_DIRECTORY}/tok": "s3cret",
		other:                          "abc",
	} {
		b, err := r.ReadFile(setting)
		if err != nil || string(b) != want {
			t.Errorf("%q: %q %v", setting, b, err)
		}
	}
	for _, s := range []string{"", "missing"} {
		if _, err := r.ReadFile(s); err == nil {
			t.Errorf("%q: want error", s)
		}
	}
	none := plugin.SecretResolver{}
	for _, s := range []string{"tok", "${CREDENTIALS_DIRECTORY}/tok"} {
		if _, err := none.ReadFile(s); err == nil || !strings.Contains(err.Error(), "CREDENTIALS_DIRECTORY") {
			t.Errorf("%q: %v", s, err)
		}
	}
	t.Setenv("CREDENTIALS_DIRECTORY", dir)
	if b, err := plugin.SecretsFromEnv().ReadFile("tok"); err != nil || string(b) != "s3cret" {
		t.Fatal(b, err)
	}
}

func TestClientPoolSharesPerKey(t *testing.T) {
	var p plugin.ClientPool
	n := 0
	mk := func() (any, error) { n++; return new(int), nil }
	a, _ := p.Get("k", mk)
	b, _ := p.Get("k", mk)
	c, _ := p.Get("other", mk)
	if a != b || a == c || n != 2 {
		t.Fatalf("n=%d", n)
	}
	if _, err := p.Get("bad", func() (any, error) { return nil, errors.New("x") }); err == nil {
		t.Fatal("error not propagated")
	}
}

func TestDecodeSettingsIsStrict(t *testing.T) {
	var s struct{ A int }
	if err := plugin.DecodeSettings(json.RawMessage(`{"A":1}`), &s); err != nil || s.A != 1 {
		t.Fatal(err)
	}
	if err := plugin.DecodeSettings(nil, &s); err != nil {
		t.Fatal(err)
	}
	if err := plugin.DecodeSettings(json.RawMessage(`{"B":1}`), &s); err == nil {
		t.Fatal("unknown field accepted")
	}
}

func TestRegistry(t *testing.T) {
	if plugin.Known("sink", "nope") || plugin.Known("bogus", "x") {
		t.Fatal("unknown reported known")
	}
	if _, err := plugin.NewSink("nope", "n", nil, plugin.Deps{}); err == nil {
		t.Fatal("want error")
	}
	plugin.RegisterReporter("test-dup", nil)
	defer func() {
		if recover() == nil {
			t.Fatal("duplicate registration must panic")
		}
	}()
	plugin.RegisterReporter("test-dup", nil)
}

func TestValidArtifactPath(t *testing.T) {
	for p, ok := range map[string]bool{
		"a": true, "a/b.txt": true, ".hidden": true, "a/.b": true, "a..b": true, "...": true,
		"": false, "/a": false, "a/": false, "a//b": false, ".": false, "..": false, "a/../b": false,
		"./a": false, "a/.": false, `a\b`: false, "a\x00b": false,
	} {
		if plugin.ValidArtifactPath(p) != ok {
			t.Errorf("%q: want %v", p, ok)
		}
	}
}
