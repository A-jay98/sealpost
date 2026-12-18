package local_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/a-jay98/sealpost/plugin"
	"github.com/a-jay98/sealpost/plugins/sink/local"
)

type noCP struct{}

func (noCP) Load(any) (bool, error) { return false, nil }
func (noCP) Save(any) error         { return nil }

func TestPutOpenListAndTamper(t *testing.T) {
	dir := t.TempDir()
	s, err := local.New("x", json.RawMessage(`{"dir":"`+dir+`"}`), plugin.Deps{})
	if err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte("sealed"), 1000)
	obj := plugin.Object{Job: "app", Run: "r1", Size: int64(len(data)), SHA256: sha256.Sum256(data), Body: bytes.NewReader(data)}
	ctx := context.Background()
	loc, err := s.Put(ctx, obj, noCP{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put(ctx, obj, noCP{}); err != nil { // idempotent
		t.Fatal(err)
	}
	rc, err := s.Open(ctx, loc)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := io.ReadAll(rc); err != nil || !bytes.Equal(got, data) {
		t.Fatal("round trip", err)
	}
	if l, _ := s.(plugin.Lister).List(ctx, "app"); len(l) != 1 {
		t.Fatalf("%v", l)
	}
	// a body that does not match the declared hash is refused and leaves nothing
	bad := obj
	bad.Run, bad.Body = "r2", bytes.NewReader(bytes.Repeat([]byte("x"), len(data)))
	if _, err := s.Put(ctx, bad, noCP{}); err == nil {
		t.Fatal("hash mismatch accepted")
	}
	if m, _ := filepath.Glob(filepath.Join(dir, "app", "r2*")); len(m) != 0 {
		t.Fatalf("leftovers %v", m)
	}
	// tampering is caught at EOF
	os.WriteFile(filepath.Join(dir, "app", "r1.age"), bytes.Repeat([]byte("x"), len(data)), 0o600)
	rc, _ = s.Open(ctx, loc)
	if _, err := io.ReadAll(rc); err == nil {
		t.Fatal("tampering not detected")
	}
	// locators cannot escape the directory
	for _, p := range []string{"../x.age", "a/../../x.age"} {
		d, _ := json.Marshal(map[string]string{"path": p})
		if _, err := s.Open(ctx, plugin.Locator{Type: "local", Data: d}); err == nil || !strings.Contains(err.Error(), "unsafe") {
			t.Errorf("%s: %v", p, err)
		}
	}
	if _, err := local.New("x", json.RawMessage(`{"dir":"rel"}`), plugin.Deps{}); err == nil {
		t.Fatal("relative dir accepted")
	}
}
