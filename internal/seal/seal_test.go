package seal_test

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"filippo.io/age"
	"github.com/klauspost/compress/zstd"

	"github.com/a-jay98/sealpost/internal/seal"
	"github.com/a-jay98/sealpost/plugin"
)

type file struct {
	path string
	open func() io.Reader
	size int64
}

type fakeRun struct {
	files []file
	man   *plugin.Manifest
}

func (r *fakeRun) Ref() plugin.RunRef         { return plugin.RunRef{Job: "j", ID: "r"} }
func (r *fakeRun) Manifest() *plugin.Manifest { return r.man }
func (r *fakeRun) Walk(ctx context.Context, fn func(plugin.Artifact) error) error {
	fs := append([]file(nil), r.files...)
	sort.Slice(fs, func(i, j int) bool { return fs[i].path < fs[j].path })
	for _, f := range fs {
		f := f
		a := plugin.Artifact{Path: f.path, Size: f.size, Mode: 0o640, ModTime: time.Unix(1_700_000_000, 0),
			Open: func() (io.ReadCloser, error) { return io.NopCloser(f.open()), nil }}
		if err := fn(a); err != nil {
			return err
		}
	}
	return nil
}

func str(path, s string) file {
	return file{path: path, size: int64(len(s)), open: func() io.Reader { return strings.NewReader(s) }}
}

func sealTo(t *testing.T, r plugin.Run, id *age.X25519Identity, w io.Writer) *seal.Result {
	t.Helper()
	res, err := seal.Seal(context.Background(), r, w, seal.Options{Job: "j", Run: "r", Recipients: []age.Recipient{id.Recipient()}, Tool: "test"})
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func ident(t *testing.T) *age.X25519Identity {
	id, err := age.GenerateX25519Identity()
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func readTree(t *testing.T, dir string) map[string]string {
	t.Helper()
	m := map[string]string{}
	filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err == nil && d.Type().IsRegular() {
			b, _ := os.ReadFile(p)
			rel, _ := filepath.Rel(dir, p)
			m[rel] = string(b)
		}
		return nil
	})
	return m
}

func TestRoundTrip(t *testing.T) {
	id := ident(t)
	run := &fakeRun{files: []file{str("b/z.txt", "zzz"), str("a.txt", "hello"), str("zero", ""), str("b/a", "x")}}
	var buf bytes.Buffer
	res := sealTo(t, run, id, &buf)
	if res.Bytes != int64(buf.Len()) || res.SHA256 != sha256.Sum256(buf.Bytes()) {
		t.Fatal("result does not describe the written bytes")
	}
	if res.Plain.Artifacts != 4 || res.Plain.Bytes != 9 {
		t.Fatalf("%+v", res.Plain)
	}
	out := t.TempDir()
	u, err := seal.Unseal(bytes.NewReader(buf.Bytes()), []age.Identity{id}, out)
	if err != nil {
		t.Fatal(err)
	}
	got := readTree(t, out)
	want := map[string]string{"a.txt": "hello", "b/z.txt": "zzz", "zero": "", "b/a": "x"}
	if len(got) != len(want) {
		t.Fatalf("%v", got)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s: %q", k, got[k])
		}
	}
	if fi, _ := os.Stat(filepath.Join(out, "a.txt")); fi.Mode().Perm() != 0o640 {
		t.Errorf("mode %v", fi.Mode())
	}
	if u.Seal.Job != "j" || u.Seal.Run != "r" || u.Seal.Artifacts[0].Path != "a.txt" || u.Seal.Artifacts[0].Mode != "0640" {
		t.Fatalf("%+v", u.Seal)
	}
}

func TestEmptyRunAndManifest(t *testing.T) {
	id := ident(t)
	var buf bytes.Buffer
	sealTo(t, &fakeRun{}, id, &buf)
	out := t.TempDir()
	u, err := seal.Unseal(&buf, []age.Identity{id}, out)
	if err != nil || len(u.Seal.Artifacts) != 0 || u.ProducerManifest != nil {
		t.Fatalf("%v %+v", err, u)
	}
	m, err := plugin.ParseManifest([]byte(`{"version":1,"labels":{"kind":"full"}}`))
	if err != nil {
		t.Fatal(err)
	}
	buf.Reset()
	sealTo(t, &fakeRun{man: m, files: []file{str("a", "1")}}, id, &buf)
	u, err = seal.Unseal(&buf, []age.Identity{id}, t.TempDir())
	if err != nil || u.ProducerManifest == nil || u.ProducerManifest.Labels["kind"] != "full" {
		t.Fatalf("%v %+v", err, u)
	}
}

func TestProducerManifestIsEnforced(t *testing.T) {
	id := ident(t)
	sum := sha256.Sum256([]byte("1"))
	good := `{"version":1,"artifacts":[{"path":"a","sha256":"` + hex.EncodeToString(sum[:]) + `"}]}`
	for name, tc := range map[string]struct {
		man   string
		files []file
		fail  bool
	}{
		"ok":          {good, []file{str("a", "1")}, false},
		"extra file":  {good, []file{str("a", "1"), str("b", "2")}, true},
		"missing":     {good, nil, true},
		"wrong hash":  {good, []file{str("a", "2")}, true},
		"no artifact": {`{"version":1}`, []file{str("anything", "2")}, false},
	} {
		m, err := plugin.ParseManifest([]byte(tc.man))
		if err != nil {
			t.Fatal(err)
		}
		_, err = seal.Seal(context.Background(), &fakeRun{man: m, files: tc.files}, io.Discard, seal.Options{Job: "j", Run: "r", Recipients: []age.Recipient{id.Recipient()}})
		var re *plugin.RunError
		if tc.fail && (!errors.As(err, &re) || re.Code != plugin.CodeSourceInvalid) {
			t.Errorf("%s: %v", name, err)
		}
		if !tc.fail && err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestSealDetectsChangingFiles(t *testing.T) {
	id := ident(t)
	grow := file{path: "g", size: 3, open: func() io.Reader { return strings.NewReader("12345") }}
	shrink := file{path: "s", size: 5, open: func() io.Reader { return strings.NewReader("12") }}
	for _, f := range []file{grow, shrink} {
		_, err := seal.Seal(context.Background(), &fakeRun{files: []file{f}}, io.Discard, seal.Options{Job: "j", Run: "r", Recipients: []age.Recipient{id.Recipient()}})
		var re *plugin.RunError
		if !errors.As(err, &re) || re.Code != plugin.CodeModified {
			t.Errorf("%s: %v", f.path, err)
		}
	}
}

func TestSealErrorCodes(t *testing.T) {
	id := ident(t)
	opts := seal.Options{Job: "j", Run: "r", Recipients: []age.Recipient{id.Recipient()}}
	bad := file{path: "r", size: 3, open: func() io.Reader { return io.MultiReader(strings.NewReader("a"), errReader{}) }}
	_, err := seal.Seal(context.Background(), &fakeRun{files: []file{bad}}, io.Discard, opts)
	if re := new(plugin.RunError); !errors.As(err, &re) || re.Code != plugin.CodeSourceIO {
		t.Errorf("read error: %v", err)
	}
	_, err = seal.Seal(context.Background(), &fakeRun{files: []file{str("a", strings.Repeat("x", 1<<20))}}, failWriter{}, opts)
	if re := new(plugin.RunError); !errors.As(err, &re) || re.Code != plugin.CodeSeal {
		t.Errorf("write error: %v", err)
	}
	_, err = seal.Seal(context.Background(), &fakeRun{files: []file{str("../x", "1")}}, io.Discard, opts)
	if re := new(plugin.RunError); !errors.As(err, &re) || re.Code != plugin.CodeSourceInvalid {
		t.Errorf("path: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err = seal.Seal(ctx, &fakeRun{files: []file{str("a", "1")}}, io.Discard, opts); !errors.Is(err, context.Canceled) {
		t.Errorf("cancel: %v", err)
	}
}

type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, errors.New("disk on fire") }

type failWriter struct{}

func (failWriter) Write([]byte) (int, error) { return 0, errors.New("disk full") }

func TestTamperAndTruncation(t *testing.T) {
	id := ident(t)
	var buf bytes.Buffer
	var data strings.Builder
	rng := rand.New(rand.NewSource(1))
	for data.Len() < 300_000 {
		data.WriteString(string(rune('a' + rng.Intn(26))))
	}
	sealTo(t, &fakeRun{files: []file{str("a", data.String()), str("b", "second")}}, id, &buf)
	good := buf.Bytes()
	unseal := func(b []byte, ids ...age.Identity) error {
		if ids == nil {
			ids = []age.Identity{id}
		}
		_, err := seal.Unseal(bytes.NewReader(b), ids, t.TempDir())
		return err
	}
	if err := unseal(good); err != nil {
		t.Fatal(err)
	}
	flip := append([]byte(nil), good...)
	flip[len(flip)/2] ^= 1
	if unseal(flip) == nil {
		t.Error("bit flip not detected")
	}
	for _, cut := range []int{1, 16, 100, 70000, len(good) / 2} {
		if unseal(good[:len(good)-cut]) == nil {
			t.Errorf("truncation by %d not detected", cut)
		}
	}
	if unseal(append(append([]byte(nil), good...), 0)) == nil {
		t.Error("trailing byte not detected")
	}
	if unseal(good, ident(t)) == nil {
		t.Error("wrong identity accepted")
	}
}

// craft builds a sealed stream from arbitrary tar entries.
func craft(t *testing.T, id *age.X25519Identity, entries func(tw *tar.Writer)) []byte {
	t.Helper()
	var buf bytes.Buffer
	ae, _ := age.Encrypt(&buf, id.Recipient())
	zw, _ := zstd.NewWriter(ae)
	tw := tar.NewWriter(zw)
	entries(tw)
	tw.Close()
	zw.Close()
	ae.Close()
	return buf.Bytes()
}

func put(tw *tar.Writer, name, body string, typ byte) {
	tw.WriteHeader(&tar.Header{Name: name, Typeflag: typ, Size: int64(len(body)), Mode: 0o644, Linkname: "/etc/passwd"})
	tw.Write([]byte(body))
}

func TestUnsealRejectsHostileArchives(t *testing.T) {
	id := ident(t)
	sealJSON := func(arts string) string {
		return `{"version":1,"format":"sealpost/v1","job":"j","run":"r","sealed_at":"2026-01-01T00:00:00Z","tool":"t","artifacts":[` + arts + `]}`
	}
	h := sha256.Sum256([]byte("x"))
	art := `{"path":"a","bytes":1,"sha256":"` + hex.EncodeToString(h[:]) + `","mode":"0644"}`
	cases := map[string]func(tw *tar.Writer){
		"dotdot": func(tw *tar.Writer) {
			put(tw, "data/../evil", "x", tar.TypeReg)
			put(tw, seal.SealEntry, sealJSON(""), tar.TypeReg)
		},
		"absolute": func(tw *tar.Writer) {
			put(tw, "data//etc/evil", "x", tar.TypeReg)
			put(tw, seal.SealEntry, sealJSON(""), tar.TypeReg)
		},
		"symlink": func(tw *tar.Writer) {
			put(tw, "data/a", "", tar.TypeSymlink)
			put(tw, seal.SealEntry, sealJSON(""), tar.TypeReg)
		},
		"outside data": func(tw *tar.Writer) {
			put(tw, "other", "x", tar.TypeReg)
			put(tw, seal.SealEntry, sealJSON(""), tar.TypeReg)
		},
		"no seal.json": func(tw *tar.Writer) { put(tw, "data/a", "x", tar.TypeReg) },
		"after seal": func(tw *tar.Writer) {
			put(tw, seal.SealEntry, sealJSON(""), tar.TypeReg)
			put(tw, "data/a", "x", tar.TypeReg)
		},
		"duplicate": func(tw *tar.Writer) {
			put(tw, "data/a", "x", tar.TypeReg)
			put(tw, "data/a", "x", tar.TypeReg)
			put(tw, seal.SealEntry, sealJSON(art), tar.TypeReg)
		},
		"hash mismatch": func(tw *tar.Writer) {
			put(tw, "data/a", "y", tar.TypeReg)
			put(tw, seal.SealEntry, sealJSON(art), tar.TypeReg)
		},
		"unlisted": func(tw *tar.Writer) {
			put(tw, "data/a", "x", tar.TypeReg)
			put(tw, seal.SealEntry, sealJSON(""), tar.TypeReg)
		},
		"listed only": func(tw *tar.Writer) { put(tw, seal.SealEntry, sealJSON(art), tar.TypeReg) },
		"file then dir": func(tw *tar.Writer) {
			put(tw, "data/a", "x", tar.TypeReg)
			put(tw, "data/a/b", "x", tar.TypeReg)
			put(tw, seal.SealEntry, sealJSON(""), tar.TypeReg)
		},
		"good control": func(tw *tar.Writer) {
			put(tw, "data/a", "x", tar.TypeReg)
			put(tw, seal.SealEntry, sealJSON(art), tar.TypeReg)
		},
	}
	for name, f := range cases {
		out := t.TempDir()
		_, err := seal.Unseal(bytes.NewReader(craft(t, id, f)), []age.Identity{id}, out)
		if name == "good control" {
			if err != nil {
				t.Errorf("control: %v", err)
			}
			continue
		}
		if err == nil {
			t.Errorf("%s: accepted", name)
		}
		if _, e := os.Lstat(filepath.Join(filepath.Dir(out), "evil")); e == nil {
			t.Errorf("%s: wrote outside the output dir", name)
		}
	}
}

// pseudo returns n bytes of incompressible data without holding them in memory.
type pseudo struct {
	rng  *rand.Rand
	left int64
}

func (p *pseudo) Read(b []byte) (int, error) {
	if p.left == 0 {
		return 0, io.EOF
	}
	if int64(len(b)) > p.left {
		b = b[:p.left]
	}
	p.rng.Read(b)
	p.left -= int64(len(b))
	return len(b), nil
}

func TestLargeFileStreams(t *testing.T) {
	const size = 96 << 20
	id := ident(t)
	big := file{path: "big", size: size, open: func() io.Reader { return &pseudo{rand.New(rand.NewSource(7)), size} }}
	f, err := os.Create(filepath.Join(t.TempDir(), "sealed"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	var peak atomic.Uint64
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		var ms runtime.MemStats
		for {
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
				runtime.ReadMemStats(&ms)
				if ms.HeapAlloc > peak.Load() {
					peak.Store(ms.HeapAlloc)
				}
			}
		}
	}()
	sealTo(t, &fakeRun{files: []file{big}}, id, f)
	out := t.TempDir()
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	if _, err := seal.Unseal(f, []age.Identity{id}, out); err != nil {
		t.Fatal(err)
	}
	close(stop)
	<-done
	if p := peak.Load(); p > 48<<20 {
		t.Errorf("peak heap %d MiB for a %d MiB file: not streaming", p>>20, size>>20)
	}
	h := sha256.New()
	io.Copy(h, &pseudo{rand.New(rand.NewSource(7)), size})
	got := sha256.New()
	rf, _ := os.Open(filepath.Join(out, "big"))
	io.Copy(got, rf)
	if !bytes.Equal(h.Sum(nil), got.Sum(nil)) {
		t.Fatal("restored content differs")
	}
}
