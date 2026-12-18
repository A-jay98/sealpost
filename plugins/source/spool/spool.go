// Package spool is the directory-spool source: producers write a run into
// <spool>/<job>/incoming/<run>/ and rename it into ready/; the shipper claims
// it by renaming it into its private work/ directory. See docs/design.md §5.
package spool

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/a-jay98/sealpost/plugin"
)

func init() { plugin.RegisterSource("spool", New) }

// Settings of the spool source.
type Settings struct {
	// KeepSucceeded keeps the last N succeeded runs in done/ (default 0:
	// delete a run once it has been shipped).
	KeepSucceeded int `json:"keep_succeeded"`
}

// Directory names below <spool>/<job>.
const (
	Incoming = "incoming"
	Ready    = "ready"
	Work     = "work"
	Failed   = "failed"
	Done     = "done"
	Status   = "status"
)

// Source implements plugin.Source (and plugin.Retrier).
type Source struct {
	job  string
	root string
	keep int
}

// New is the registry factory. name is the job name.
func New(name string, cfg json.RawMessage, d plugin.Deps) (plugin.Source, error) {
	var s Settings
	if err := plugin.DecodeSettings(cfg, &s); err != nil {
		return nil, err
	}
	if s.KeepSucceeded < 0 {
		return nil, errors.New("settings: keep_succeeded must not be negative")
	}
	if d.SpoolDir == "" {
		return nil, errors.New("spool source needs spool_dir")
	}
	src := &Source{job: name, root: filepath.Join(d.SpoolDir, name), keep: s.KeepSucceeded}
	return src, nil
}

// Dir returns <spool>/<job>/<sub>.
func (s *Source) Dir(sub string) string { return filepath.Join(s.root, sub) }

// Ensure creates missing spool directories with the documented modes. Existing
// directories are left alone (the NixOS module sets owners and modes).
func (s *Source) Ensure() error {
	for _, d := range []struct {
		name string
		mode fs.FileMode
	}{
		{Incoming, 0o770 | fs.ModeSetgid}, {Ready, 0o770 | fs.ModeSetgid},
		{Work, 0o700}, {Failed, 0o700}, {Done, 0o700}, {Status, 0o750 | fs.ModeSetgid},
	} {
		p := s.Dir(d.name)
		if _, err := os.Lstat(p); err == nil {
			continue
		}
		if err := os.MkdirAll(p, 0o700); err != nil {
			return err
		}
		// setgid is best effort: it needs the directory's group to be one of ours.
		if err := os.Chmod(p, d.mode); err != nil {
			if err := os.Chmod(p, d.mode&^fs.ModeSetgid); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Source) list(sub string) ([]plugin.RunRef, error) {
	if err := s.Ensure(); err != nil {
		return nil, err
	}
	des, err := os.ReadDir(s.Dir(sub))
	if err != nil {
		return nil, err
	}
	type item struct {
		ref plugin.RunRef
		mod time.Time
	}
	var items []item
	for _, de := range des {
		name := de.Name()
		if len(name) > 0 && name[0] == '.' && sub == Work {
			continue
		}
		fi, err := os.Lstat(filepath.Join(s.Dir(sub), name))
		if err != nil {
			continue
		}
		if !plugin.RunIDRE.MatchString(name) || !fi.IsDir() {
			if sub == Ready {
				if err := s.quarantine(name); err != nil {
					return nil, err
				}
			}
			continue
		}
		items = append(items, item{plugin.RunRef{Job: s.job, ID: name}, fi.ModTime()})
	}
	sort.Slice(items, func(i, j int) bool {
		if !items[i].mod.Equal(items[j].mod) {
			return items[i].mod.Before(items[j].mod)
		}
		return items[i].ref.ID < items[j].ref.ID
	})
	refs := make([]plugin.RunRef, len(items))
	for i, it := range items {
		refs[i] = it.ref
	}
	return refs, nil
}

// quarantine moves an unusable entry of ready/ to failed/ so ready/ drains.
func (s *Source) quarantine(name string) error {
	dst := name
	if !plugin.RunIDRE.MatchString(name) {
		sum := sha256.Sum256([]byte(name))
		dst = "invalid-" + hex.EncodeToString(sum[:6])
	}
	return s.moveTo(filepath.Join(s.Dir(Ready), name), Failed, dst)
}

func (s *Source) moveTo(src, sub, name string) error {
	dst := filepath.Join(s.Dir(sub), name)
	if _, err := os.Lstat(dst); err == nil {
		dst = fmt.Sprintf("%s.%d", dst, time.Now().UnixNano())
	}
	return os.Rename(src, dst)
}

// Pending lists runs in ready/, oldest first.
func (s *Source) Pending(ctx context.Context) ([]plugin.RunRef, error) { return s.list(Ready) }

// Claimed lists runs in work/, oldest first.
func (s *Source) Claimed(ctx context.Context) ([]plugin.RunRef, error) { return s.list(Work) }

// Claim renames ready/<id> to work/<id> (or reopens work/<id>) and validates it.
func (s *Source) Claim(ctx context.Context, ref plugin.RunRef) (plugin.Run, error) {
	if err := s.Ensure(); err != nil {
		return nil, err
	}
	if !plugin.RunIDRE.MatchString(ref.ID) || ref.Job != s.job {
		return nil, plugin.Errorf(plugin.CodeInternal, "bad run ref %v", ref)
	}
	ready, work := filepath.Join(s.Dir(Ready), ref.ID), filepath.Join(s.Dir(Work), ref.ID)
	// An already claimed run wins: this is how in-flight runs are reopened, even
	// if a producer has meanwhile put a run with the same id into ready/ (the
	// core rejects that one later, once it sees the existing record).
	if _, err := os.Lstat(work); err != nil {
		if _, rerr := os.Lstat(ready); rerr != nil {
			return nil, plugin.Errorf(plugin.CodeSourceIO, "run %s not found", ref.ID)
		}
		if err := os.Rename(ready, work); err != nil {
			// A run directory that is not group-writable cannot be moved
			// (renaming a directory updates its ".."). It stays in ready/.
			return nil, classify("claim", err)
		}
	}
	return scan(ref, work)
}

// Release deletes (or keeps) a succeeded run and moves a failed one to failed/.
func (s *Source) Release(ctx context.Context, ref plugin.RunRef, out plugin.Outcome) error {
	work := filepath.Join(s.Dir(Work), ref.ID)
	if _, err := os.Lstat(work); errors.Is(err, fs.ErrNotExist) {
		return nil // already released
	}
	if !out.Success {
		return s.moveTo(work, Failed, ref.ID)
	}
	if s.keep == 0 {
		return os.RemoveAll(work)
	}
	if err := s.moveTo(work, Done, ref.ID); err != nil {
		return err
	}
	return s.prune()
}

func (s *Source) prune() error {
	des, err := os.ReadDir(s.Dir(Done))
	if err != nil {
		return err
	}
	type item struct {
		name string
		mod  time.Time
	}
	var items []item
	for _, de := range des {
		if fi, err := de.Info(); err == nil {
			items = append(items, item{de.Name(), fi.ModTime()})
		}
	}
	sort.Slice(items, func(i, j int) bool { return items[i].mod.After(items[j].mod) })
	for i := s.keep; i < len(items); i++ {
		if err := os.RemoveAll(filepath.Join(s.Dir(Done), items[i].name)); err != nil {
			return err
		}
	}
	return nil
}

// Reject moves an unclaimed run to failed/ without reading it.
func (s *Source) Reject(ctx context.Context, ref plugin.RunRef, why *plugin.RunError) error {
	src := filepath.Join(s.Dir(Ready), ref.ID)
	if _, err := os.Lstat(src); err != nil {
		return err
	}
	dst := filepath.Join(s.Dir(Failed), fmt.Sprintf("%s.rejected-%d", ref.ID, time.Now().UnixNano()))
	return os.Rename(src, dst)
}

// Retry moves failed/<id> back to work/<id> so the run can be claimed again.
func (s *Source) Retry(ctx context.Context, ref plugin.RunRef) error {
	if err := s.Ensure(); err != nil {
		return err
	}
	dst := filepath.Join(s.Dir(Work), ref.ID)
	if _, err := os.Lstat(dst); err == nil {
		return fmt.Errorf("run %s is already in work/", ref.ID)
	}
	return os.Rename(filepath.Join(s.Dir(Failed), ref.ID), dst)
}
