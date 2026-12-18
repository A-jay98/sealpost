// Package core implements the run state, the ship loop and the plugin wiring.
package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	"github.com/a-jay98/sealpost/internal/fsutil"
	"github.com/a-jay98/sealpost/plugin"
)

// Store is the state directory: per job run records, staging files,
// checkpoints and the job lock.
type Store struct{ dir string }

// NewStore returns a store rooted at dir.
func NewStore(dir string) *Store { return &Store{dir: dir} }

func (s *Store) job(job string) string { return filepath.Join(s.dir, "jobs", job) }
func (s *Store) recordPath(job, run string) string {
	return filepath.Join(s.job(job), "runs", run+".json")
}

// Staging is the path of the sealed object of a run.
func (s *Store) Staging(job, run string) string {
	return filepath.Join(s.job(job), "staging", run+".age")
}

// PluginDir is the private state directory of a plugin instance.
func (s *Store) PluginDir(kind, name string) (string, error) {
	d := filepath.Join(s.dir, "plugins", kind+"-"+name)
	return d, os.MkdirAll(d, 0o700)
}

func (s *Store) ensure(job string) error {
	for _, d := range []string{"runs", "staging", "checkpoints"} {
		if err := os.MkdirAll(filepath.Join(s.job(job), d), 0o700); err != nil {
			return err
		}
	}
	return nil
}

// Load returns the record of a run, or nil if there is none.
func (s *Store) Load(job, run string) (*plugin.RunRecord, error) {
	b, err := os.ReadFile(s.recordPath(job, run))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var r plugin.RunRecord
	if err := json.Unmarshal(b, &r); err != nil {
		return nil, fmt.Errorf("record %s/%s: %w", job, run, err)
	}
	return &r, nil
}

// Save writes a record atomically.
func (s *Store) Save(r *plugin.RunRecord) error {
	if err := s.ensure(r.Job); err != nil {
		return err
	}
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	return fsutil.WriteAtomic(s.recordPath(r.Job, r.Run), append(b, '\n'), 0o600)
}

// Records returns all records of a job, newest claim first.
func (s *Store) Records(job string) ([]plugin.RunRecord, error) {
	des, err := os.ReadDir(filepath.Join(s.job(job), "runs"))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []plugin.RunRecord
	for _, de := range des {
		n := de.Name()
		if !strings.HasSuffix(n, ".json") || strings.HasPrefix(n, ".") {
			continue
		}
		r, err := s.Load(job, strings.TrimSuffix(n, ".json"))
		if err != nil || r == nil {
			continue
		}
		out = append(out, *r)
	}
	sort.Slice(out, func(i, j int) bool {
		return claimed(out[i]).After(claimed(out[j])) || (claimed(out[i]).Equal(claimed(out[j])) && out[i].Run > out[j].Run)
	})
	return out, nil
}

func claimed(r plugin.RunRecord) time.Time {
	if r.ClaimedAt == nil {
		return time.Time{}
	}
	return *r.ClaimedAt
}

// Lock takes the per-job lock, waiting up to timeout.
func (s *Store) Lock(ctx context.Context, job string, timeout time.Duration) (func(), error) {
	if err := s.ensure(job); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(s.job(job), "lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	deadline := time.Now().Add(timeout)
	for {
		err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB)
		if err == nil {
			return func() { _ = unix.Flock(int(f.Fd()), unix.LOCK_UN); f.Close() }, nil
		}
		if !errors.Is(err, unix.EWOULDBLOCK) {
			f.Close()
			return nil, err
		}
		if time.Now().After(deadline) {
			f.Close()
			return nil, fmt.Errorf("job %s: timed out waiting for another sealpost process", job)
		}
		select {
		case <-ctx.Done():
			f.Close()
			return nil, ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// RemoveRunFiles deletes the staging file and checkpoints of a run.
func (s *Store) RemoveRunFiles(job, run string) {
	_ = os.Remove(s.Staging(job, run))
	_ = os.Remove(s.Staging(job, run) + ".tmp")
	for _, p := range s.checkpointGlob(job, run) {
		_ = os.Remove(p)
	}
}

// checkpoint is the file-backed plugin.Checkpoint of one (job, run, sink).
type checkpoint struct{ path string }

func (s *Store) Checkpoint(job, run, sink string) plugin.Checkpoint {
	return checkpoint{filepath.Join(s.job(job), "checkpoints", run+"@"+sink+".json")}
}

func (c checkpoint) Load(v any) (bool, error) {
	b, err := os.ReadFile(c.path)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, json.Unmarshal(b, v)
}

func (c checkpoint) Save(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return fsutil.WriteAtomic(c.path, b, 0o600)
}

func (s *Store) checkpointGlob(job, run string) []string {
	m, _ := filepath.Glob(filepath.Join(s.job(job), "checkpoints", run+"@*.json"))
	return m
}
