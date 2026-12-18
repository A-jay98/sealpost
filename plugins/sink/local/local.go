// Package local is a sink that stores sealed objects in a directory:
// <dir>/<job>/<run>.age plus a <run>.json sidecar with size and sha256. It is
// handy for a second copy on a mounted disk or a network share.
package local

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/a-jay98/sealpost/internal/fsutil"
	"github.com/a-jay98/sealpost/plugin"
)

func init() { plugin.RegisterSink("local", New) }

// Settings of the local sink.
type Settings struct {
	Dir string `json:"dir"`
}

type locData struct {
	Path string `json:"path"` // relative to dir, or absolute
}

type sidecar struct {
	Version int    `json:"version"`
	Job     string `json:"job"`
	Run     string `json:"run"`
	Bytes   int64  `json:"bytes"`
	SHA256  string `json:"sha256"`
}

// Sink implements plugin.Sink, RefParser and Lister.
type Sink struct{ dir string }

// New is the registry factory.
func New(name string, cfg json.RawMessage, d plugin.Deps) (plugin.Sink, error) {
	var s Settings
	if err := plugin.DecodeSettings(cfg, &s); err != nil {
		return nil, err
	}
	if s.Dir == "" || !filepath.IsAbs(s.Dir) {
		return nil, errors.New("settings: dir must be an absolute path")
	}
	return &Sink{dir: s.Dir}, nil
}

func (s *Sink) Put(ctx context.Context, obj plugin.Object, cp plugin.Checkpoint) (plugin.Locator, error) {
	rel := filepath.Join(obj.Job, obj.Run+".age")
	loc, _ := json.Marshal(locData{Path: filepath.ToSlash(rel)})
	locator := plugin.Locator{Type: "local", Data: loc}
	final := filepath.Join(s.dir, rel)
	side := strings.TrimSuffix(final, ".age") + ".json"
	want := hex.EncodeToString(obj.SHA256[:])

	if b, err := os.ReadFile(side); err == nil {
		var sc sidecar
		if json.Unmarshal(b, &sc) == nil && sc.SHA256 == want && sc.Bytes == obj.Size {
			if fi, err := os.Stat(final); err == nil && fi.Size() == obj.Size {
				return locator, nil // already stored
			}
		}
	}
	if err := os.MkdirAll(filepath.Dir(final), 0o700); err != nil {
		return plugin.Locator{}, err
	}
	tmp := final + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return plugin.Locator{}, err
	}
	defer os.Remove(tmp)
	vr := plugin.VerifiedReader(io.NopCloser(io.NewSectionReader(obj.Body, 0, obj.Size)), obj.Size, obj.SHA256)
	_, err = io.Copy(f, &ctxReader{ctx, vr})
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return plugin.Locator{}, err
	}
	if err := os.Rename(tmp, final); err != nil {
		return plugin.Locator{}, err
	}
	b, _ := json.MarshalIndent(sidecar{Version: 1, Job: obj.Job, Run: obj.Run, Bytes: obj.Size, SHA256: want}, "", "  ")
	if err := fsutil.WriteAtomic(side, append(b, '\n'), 0o600); err != nil {
		return plugin.Locator{}, err
	}
	return locator, nil
}

func (s *Sink) resolve(loc plugin.Locator) (string, error) {
	if loc.Type != "local" {
		return "", fmt.Errorf("locator type %q is not a local locator", loc.Type)
	}
	var d locData
	if err := json.Unmarshal(loc.Data, &d); err != nil || d.Path == "" {
		return "", errors.New("bad local locator")
	}
	p := filepath.FromSlash(d.Path)
	if filepath.IsAbs(p) {
		return filepath.Clean(p), nil
	}
	if !fs.ValidPath(d.Path) {
		return "", fmt.Errorf("unsafe locator path %q", d.Path)
	}
	return filepath.Join(s.dir, p), nil
}

func (s *Sink) Open(ctx context.Context, loc plugin.Locator) (io.ReadCloser, error) {
	p, err := s.resolve(loc)
	if err != nil {
		return nil, err
	}
	b, err := os.ReadFile(strings.TrimSuffix(p, ".age") + ".json")
	if err != nil {
		return nil, fmt.Errorf("read sidecar: %w", err)
	}
	var sc sidecar
	if err := json.Unmarshal(b, &sc); err != nil || sc.Version != 1 {
		return nil, errors.New("bad sidecar")
	}
	raw, err := hex.DecodeString(sc.SHA256)
	if err != nil || len(raw) != 32 {
		return nil, errors.New("bad sidecar sha256")
	}
	var sum [32]byte
	copy(sum[:], raw)
	f, err := os.Open(p)
	if err != nil {
		return nil, err
	}
	return plugin.VerifiedReader(f, sc.Bytes, sum), nil
}

// ParseRef accepts the path of a <run>.age file.
func (s *Sink) ParseRef(ref string) (plugin.Locator, error) {
	if !strings.HasSuffix(ref, ".age") {
		return plugin.Locator{}, fmt.Errorf("%q is not a .age file", ref)
	}
	abs, err := filepath.Abs(ref)
	if err != nil {
		return plugin.Locator{}, err
	}
	data, _ := json.Marshal(locData{Path: abs})
	return plugin.Locator{Type: "local", Data: data}, nil
}

// List returns the stored runs of a job, sorted by name.
func (s *Sink) List(ctx context.Context, job string) ([]plugin.Locator, error) {
	m, err := filepath.Glob(filepath.Join(s.dir, job, "*.age"))
	if err != nil {
		return nil, err
	}
	sort.Strings(m)
	var out []plugin.Locator
	for _, p := range m {
		rel, _ := filepath.Rel(s.dir, p)
		data, _ := json.Marshal(locData{Path: filepath.ToSlash(rel)})
		out = append(out, plugin.Locator{Type: "local", Data: data})
	}
	return out, nil
}

type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (c *ctxReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}
