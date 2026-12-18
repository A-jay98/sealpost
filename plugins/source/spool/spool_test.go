package spool_test

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/a-jay98/sealpost/plugin"
	"github.com/a-jay98/sealpost/plugins/source/spool"
)

func newSource(t *testing.T, settings string) (*spool.Source, string) {
	t.Helper()
	root := t.TempDir()
	s, err := spool.New("app", []byte(settings), plugin.Deps{SpoolDir: root})
	if err != nil {
		t.Fatal(err)
	}
	return s.(*spool.Source), root
}

func put(t *testing.T, s *spool.Source, run string, files map[string]string) string {
	t.Helper()
	if err := s.Ensure(); err != nil {
		t.Fatal(err)
	}
	d := filepath.Join(s.Dir(spool.Ready), run)
	os.MkdirAll(d, 0o770)
	for p, c := range files {
		fp := filepath.Join(d, p)
		os.MkdirAll(filepath.Dir(fp), 0o770)
		if err := os.WriteFile(fp, []byte(c), 0o640); err != nil {
			t.Fatal(err)
		}
	}
	return d
}

func ids(refs []plugin.RunRef) []string {
	var o []string
	for _, r := range refs {
		o = append(o, r.ID)
	}
	return o
}

func code(err error) string {
	var re *plugin.RunError
	if errors.As(err, &re) {
		return re.Code
	}
	return "<" + errorString(err) + ">"
}

func errorString(err error) string {
	if err == nil {
		return "nil"
	}
	return err.Error()
}

func walkAll(t *testing.T, r plugin.Run) map[string]string {
	t.Helper()
	got := map[string]string{}
	var order []string
	err := r.Walk(context.Background(), func(a plugin.Artifact) error {
		rc, err := a.Open()
		if err != nil {
			return err
		}
		defer rc.Close()
		b, err := io.ReadAll(rc)
		if err != nil {
			return err
		}
		got[a.Path] = string(b)
		order = append(order, a.Path)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i < len(order); i++ {
		if order[i-1] >= order[i] {
			t.Fatalf("not lexical: %v", order)
		}
	}
	return got
}

func TestClaimWalkRelease(t *testing.T) {
	s, _ := newSource(t, `{}`)
	put(t, s, "r1", map[string]string{"b": "2", "a/x": "1", "a/y": "3", "sealpost.json": `{"version":1,"producer":{"name":"p"}}`})
	ctx := context.Background()
	refs, err := s.Pending(ctx)
	if err != nil || len(refs) != 1 || refs[0].ID != "r1" {
		t.Fatalf("%v %v", refs, err)
	}
	run, err := s.Claim(ctx, refs[0])
	if err != nil {
		t.Fatal(err)
	}
	if run.Manifest() == nil || run.Manifest().Producer.Name != "p" {
		t.Fatalf("manifest %+v", run.Manifest())
	}
	if got := walkAll(t, run); len(got) != 3 || got["a/x"] != "1" || got["b"] != "2" {
		t.Fatalf("%v", got) // sealpost.json is not an artifact
	}
	if p, _ := s.Pending(ctx); len(p) != 0 {
		t.Fatal("still pending")
	}
	if c, _ := s.Claimed(ctx); len(c) != 1 {
		t.Fatalf("claimed %v", c)
	}
	// claiming again reopens
	if _, err := s.Claim(ctx, refs[0]); err != nil {
		t.Fatal(err)
	}
	if err := s.Release(ctx, refs[0], plugin.Outcome{Success: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(filepath.Join(s.Dir(spool.Work), "r1")); err == nil {
		t.Fatal("work/r1 should be deleted")
	}
	if err := s.Release(ctx, refs[0], plugin.Outcome{Success: true}); err != nil {
		t.Fatal("release must be idempotent:", err)
	}
}

func TestOldestFirst(t *testing.T) {
	s, _ := newSource(t, `{}`)
	for i, id := range []string{"c", "a", "b"} {
		d := put(t, s, id, map[string]string{"f": "x"})
		ts := time.Now().Add(time.Duration(i) * time.Hour)
		os.Chtimes(d, ts, ts)
	}
	refs, _ := s.Pending(context.Background())
	if got := strings.Join(ids(refs), ""); got != "cab" {
		t.Fatal(got)
	}
}

func TestKeepSucceededAndFailedRetry(t *testing.T) {
	s, _ := newSource(t, `{"keep_succeeded":2}`)
	ctx := context.Background()
	for i, id := range []string{"r1", "r2", "r3"} {
		put(t, s, id, map[string]string{"f": id})
		ref := plugin.RunRef{Job: "app", ID: id}
		if _, err := s.Claim(ctx, ref); err != nil {
			t.Fatal(err)
		}
		s.Release(ctx, ref, plugin.Outcome{Success: true})
		d := filepath.Join(s.Dir(spool.Done), id)
		ts := time.Now().Add(time.Duration(i) * time.Minute)
		os.Chtimes(d, ts, ts)
	}
	// prune happens on release: only the newest two remain (r3 was just pruned against old mtimes)
	entries, _ := os.ReadDir(s.Dir(spool.Done))
	if len(entries) != 2 {
		t.Fatalf("done/: %v", entries)
	}
	put(t, s, "f1", map[string]string{"f": "x"})
	ref := plugin.RunRef{Job: "app", ID: "f1"}
	s.Claim(ctx, ref)
	if err := s.Release(ctx, ref, plugin.Outcome{Error: plugin.Errorf("internal", "x")}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(filepath.Join(s.Dir(spool.Failed), "f1")); err != nil {
		t.Fatal(err)
	}
	if err := s.Retry(ctx, ref); err != nil {
		t.Fatal(err)
	}
	if c, _ := s.Claimed(ctx); len(c) != 1 || c[0].ID != "f1" {
		t.Fatalf("%v", c)
	}
}

func TestDuplicateAndReject(t *testing.T) {
	s, _ := newSource(t, `{}`)
	ctx := context.Background()
	put(t, s, "r1", map[string]string{"f": "1"})
	ref := plugin.RunRef{Job: "app", ID: "r1"}
	if _, err := s.Claim(ctx, ref); err != nil {
		t.Fatal(err)
	}
	put(t, s, "r1", map[string]string{"f": "2"}) // same id arrives again
	// the claimed run wins; the newcomer stays pending until rejected
	run, err := s.Claim(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	if got := walkAll(t, run); got["f"] != "1" {
		t.Fatalf("reopened the wrong run: %v", got)
	}
	if err := s.Reject(ctx, ref, plugin.ErrDuplicate); err != nil {
		t.Fatal(err)
	}
	if p, _ := s.Pending(ctx); len(p) != 0 {
		t.Fatal("ready/ must drain")
	}
	if m, _ := filepath.Glob(filepath.Join(s.Dir(spool.Failed), "r1.rejected-*")); len(m) != 1 {
		t.Fatal(m)
	}
}

func TestHardLinksAreRejected(t *testing.T) {
	s, root := newSource(t, `{}`)
	outside := filepath.Join(root, "outside")
	os.WriteFile(outside, []byte("x"), 0o640)
	d := put(t, s, "r1", map[string]string{"a": "1"})
	if err := os.Link(outside, filepath.Join(d, "l")); err != nil {
		t.Skip(err)
	}
	if _, err := s.Claim(context.Background(), plugin.RunRef{Job: "app", ID: "r1"}); code(err) != plugin.CodeSourceInvalid {
		t.Fatal(err)
	}
}

func TestPendingQuarantinesJunk(t *testing.T) {
	s, _ := newSource(t, `{}`)
	put(t, s, "ok", map[string]string{"f": "1"})
	os.WriteFile(filepath.Join(s.Dir(spool.Ready), "file.txt"), []byte("x"), 0o600) // a file, not a run
	os.Mkdir(filepath.Join(s.Dir(spool.Ready), "has space"), 0o770)                 // invalid id
	os.Symlink("/tmp", filepath.Join(s.Dir(spool.Ready), "link"))                   // symlink as a run
	refs, err := s.Pending(context.Background())
	if err != nil || len(refs) != 1 || refs[0].ID != "ok" {
		t.Fatalf("%v %v", refs, err)
	}
	left, _ := os.ReadDir(s.Dir(spool.Ready))
	if len(left) != 1 {
		t.Fatalf("ready/: %v", left)
	}
	if q, _ := os.ReadDir(s.Dir(spool.Failed)); len(q) != 3 {
		t.Fatalf("failed/: %v", q)
	}
}

func TestClaimRejectsLinksAndSpecialFiles(t *testing.T) {
	ctx := context.Background()
	for name, mk := range map[string]func(dir string) error{
		"symlink to file": func(d string) error { return os.Symlink("/etc/hostname", filepath.Join(d, "l")) },
		"symlink to dir":  func(d string) error { return os.Symlink("/", filepath.Join(d, "l")) },
		"nested symlink": func(d string) error {
			os.Mkdir(filepath.Join(d, "sub"), 0o770)
			return os.Symlink("../..", filepath.Join(d, "sub", "l"))
		},
		"dangling symlink":  func(d string) error { return os.Symlink("nowhere", filepath.Join(d, "l")) },
		"fifo":              func(d string) error { return mkfifo(filepath.Join(d, "p")) },
		"backslash in name": func(d string) error { return os.WriteFile(filepath.Join(d, `a\b`), nil, 0o640) },
	} {
		s, _ := newSource(t, `{}`)
		d := put(t, s, "r1", map[string]string{"ok": "1"})
		if err := mk(d); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		_, err := s.Claim(ctx, plugin.RunRef{Job: "app", ID: "r1"})
		if code(err) != plugin.CodeSourceInvalid {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestClaimRejectsSymlinkedRunDir(t *testing.T) {
	s, root := newSource(t, `{}`)
	s.Ensure()
	os.Mkdir(filepath.Join(root, "elsewhere"), 0o770)
	os.WriteFile(filepath.Join(root, "elsewhere", "secret"), []byte("s"), 0o640)
	// A symlink in ready/ is quarantined by Pending; a symlink swapped in as work/<id> is refused at claim.
	os.Symlink(filepath.Join(root, "elsewhere"), filepath.Join(s.Dir(spool.Work), "r1"))
	_, err := s.Claim(context.Background(), plugin.RunRef{Job: "app", ID: "r1"})
	if code(err) != plugin.CodeSourceInvalid {
		t.Fatal(err)
	}
}

func TestManifestValidation(t *testing.T) {
	for name, man := range map[string]string{
		"unknown field":  `{"version":1,"bogus":1}`,
		"bad version":    `{"version":2}`,
		"dotdot":         `{"version":1,"artifacts":[{"path":"a/../b"}]}`,
		"absolute":       `{"version":1,"artifacts":[{"path":"/a"}]}`,
		"trailing slash": `{"version":1,"artifacts":[{"path":"a/"}]}`,
		"empty segment":  `{"version":1,"artifacts":[{"path":"a//b"}]}`,
		"backslash":      `{"version":1,"artifacts":[{"path":"a\\b"}]}`,
		"dot":            `{"version":1,"artifacts":[{"path":"./a"}]}`,
		"bad sha":        `{"version":1,"artifacts":[{"path":"a","sha256":"zz"}]}`,
		"duplicate":      `{"version":1,"artifacts":[{"path":"a"},{"path":"a"}]}`,
		"bad label":      `{"version":1,"labels":{"Bad Key":"x"}}`,
		"not json":       `nope`,
	} {
		s, _ := newSource(t, `{}`)
		put(t, s, "r1", map[string]string{"a": "1", "sealpost.json": man})
		_, err := s.Claim(context.Background(), plugin.RunRef{Job: "app", ID: "r1"})
		if code(err) != plugin.CodeSourceInvalid {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestModifiedAfterClaimIsDetected(t *testing.T) {
	ctx := context.Background()
	for name, mutate := range map[string]func(p string){
		"grown":   func(p string) { f, _ := os.OpenFile(p, os.O_APPEND|os.O_WRONLY, 0); f.WriteString("more"); f.Close() },
		"touched": func(p string) { ts := time.Now().Add(time.Hour); os.Chtimes(p, ts, ts) },
		"swapped": func(p string) { os.Remove(p); os.Symlink("/etc/hostname", p) },
	} {
		s, _ := newSource(t, `{}`)
		put(t, s, "r1", map[string]string{"a": "hello"})
		run, err := s.Claim(ctx, plugin.RunRef{Job: "app", ID: "r1"})
		if err != nil {
			t.Fatal(err)
		}
		mutate(filepath.Join(s.Dir(spool.Work), "r1", "a"))
		err = run.Walk(ctx, func(a plugin.Artifact) error {
			rc, err := a.Open()
			if err != nil {
				return err
			}
			defer rc.Close()
			_, err = io.Copy(io.Discard, rc)
			return err
		})
		if c := code(err); c != plugin.CodeModified && (name != "swapped" || c != plugin.CodeSourceInvalid) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestChangeDuringReadIsDetected(t *testing.T) {
	s, _ := newSource(t, `{}`)
	put(t, s, "r1", map[string]string{"a": strings.Repeat("x", 1<<16)})
	run, _ := s.Claim(context.Background(), plugin.RunRef{Job: "app", ID: "r1"})
	err := run.Walk(context.Background(), func(a plugin.Artifact) error {
		rc, err := a.Open()
		if err != nil {
			return err
		}
		defer rc.Close()
		buf := make([]byte, 100)
		rc.Read(buf)
		f, _ := os.OpenFile(filepath.Join(s.Dir(spool.Work), "r1", "a"), os.O_APPEND|os.O_WRONLY, 0)
		f.WriteString("y")
		f.Close()
		_, err = io.Copy(io.Discard, rc)
		return err
	})
	if code(err) != plugin.CodeModified {
		t.Fatal(err)
	}
}

func TestPermissionsAreChecked(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root bypasses permission checks")
	}
	ctx := context.Background()
	for name, mk := range map[string]func(d string){
		"unreadable file": func(d string) { os.Chmod(filepath.Join(d, "a"), 0o000) },
		"read-only dir":   func(d string) { os.Chmod(d, 0o500) },
		"unreadable subdir": func(d string) {
			os.Mkdir(filepath.Join(d, "s"), 0o770)
			os.WriteFile(filepath.Join(d, "s", "f"), nil, 0o640)
			os.Chmod(filepath.Join(d, "s"), 0o000)
		},
		"non-deletable subdir": func(d string) {
			os.Mkdir(filepath.Join(d, "s"), 0o770)
			os.WriteFile(filepath.Join(d, "s", "f"), nil, 0o640)
			os.Chmod(filepath.Join(d, "s"), 0o500)
		},
	} {
		s, root := newSource(t, `{}`)
		d := put(t, s, "r1", map[string]string{"a": "1"})
		mk(d)
		_, err := s.Claim(ctx, plugin.RunRef{Job: "app", ID: "r1"})
		if code(err) != plugin.CodePermissions {
			t.Errorf("%s: %v", name, err)
		}
		filepath.WalkDir(root, func(p string, de os.DirEntry, _ error) error { os.Chmod(p, 0o700); return nil })
	}
}

func TestProduce(t *testing.T) {
	root := t.TempDir()
	o := spool.ProduceOptions{SpoolDir: root, Job: "app", Stderr: io.Discard}
	o.Cmd = []string{"sh", "-c", `echo hi > "$SEALPOST_OUT/a" && mkdir "$SEALPOST_OUT/d" && echo x > "$SEALPOST_OUT/d/b"`}
	id, err := spool.Produce(context.Background(), o)
	if err != nil {
		t.Fatal(err)
	}
	ready := filepath.Join(root, "app", "ready", id)
	fi, err := os.Stat(filepath.Join(ready, "d", "b"))
	if err != nil || fi.Mode().Perm()&0o040 == 0 || fi.Mode().Perm()&0o007 != 0 {
		t.Fatalf("file mode %v %v", fi, err)
	}
	if di, _ := os.Stat(filepath.Join(ready, "d")); di.Mode().Perm()&0o070 != 0o070 {
		t.Fatalf("dir mode %v", di.Mode())
	}
	if m, _ := os.ReadDir(filepath.Join(root, "app", "incoming")); len(m) != 0 {
		t.Fatal("incoming/ not empty")
	}
	// failing command leaves nothing behind; id reuse and symlinks are refused
	o.Cmd = []string{"sh", "-c", `echo x > "$SEALPOST_OUT/a"; exit 3`}
	o.RunID = "bad"
	if _, err := spool.Produce(context.Background(), o); err == nil {
		t.Fatal("want error")
	}
	o.Cmd = []string{"sh", "-c", `ln -s /etc/passwd "$SEALPOST_OUT/l"`}
	o.RunID = "link"
	if _, err := spool.Produce(context.Background(), o); err == nil {
		t.Fatal("symlink accepted")
	}
	o.Cmd, o.RunID = []string{"true"}, id
	if _, err := spool.Produce(context.Background(), o); err == nil || !strings.Contains(err.Error(), "already used") {
		t.Fatal(err)
	}
	for _, d := range []string{"incoming", "ready"} {
		m, _ := os.ReadDir(filepath.Join(root, "app", d))
		if d == "incoming" && len(m) != 0 || d == "ready" && len(m) != 1 {
			t.Fatalf("%s: %v", d, m)
		}
	}
}
