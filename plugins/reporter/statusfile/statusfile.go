// Package statusfile is a reporter that writes run records where producers
// can read them: <spool>/<job>/status/runs/<run>.json and status/latest.json.
// Producers use them to show "last backup ok/failed" without any credentials.
package statusfile

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/a-jay98/sealpost/internal/fsutil"
	"github.com/a-jay98/sealpost/plugin"
)

func init() { plugin.RegisterReporter("status-file", New) }

// Settings of the status-file reporter.
type Settings struct {
	// Keep is how many per-run files to retain per job (default 200).
	Keep int `json:"keep"`
}

// Reporter implements plugin.Reporter.
type Reporter struct {
	spool string
	keep  int
}

// New is the registry factory.
func New(name string, cfg json.RawMessage, d plugin.Deps) (plugin.Reporter, error) {
	var s Settings
	if err := plugin.DecodeSettings(cfg, &s); err != nil {
		return nil, err
	}
	if s.Keep < 0 {
		return nil, errors.New("settings: keep must not be negative")
	}
	if s.Keep == 0 {
		s.Keep = 200
	}
	if d.SpoolDir == "" {
		return nil, errors.New("status-file reporter needs spool_dir")
	}
	return &Reporter{spool: d.SpoolDir, keep: s.Keep}, nil
}

// Report writes the run record of run.* events.
func (r *Reporter) Report(ctx context.Context, ev plugin.Event) error {
	if ev.Record == nil || ev.Kind == plugin.EventInventory {
		return nil
	}
	rec := ev.Record.Clone()
	if rec.Seal != nil {
		rec.Seal.Recipients = nil
	}
	final := rec.Terminal()
	rec.Final = &final
	b, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return err
	}
	b = append(b, '\n')
	dir := filepath.Join(r.spool, rec.Job, "status")
	runs := filepath.Join(dir, "runs")
	if err := ensureReadable(runs); err != nil {
		return err
	}
	if err := fsutil.WriteAtomic(filepath.Join(runs, rec.Run+".json"), b, 0o640); err != nil {
		return err
	}
	if err := fsutil.WriteAtomic(filepath.Join(dir, "latest.json"), b, 0o640); err != nil {
		return err
	}
	return r.prune(runs)
}

// ensureReadable creates dir so the job's group can read it. The mode is set
// with chmod because the shipper's umask (0077 when hardened) would otherwise
// strip group access; setgid keeps the group on the files inside.
func ensureReadable(dir string) error {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return err
	}
	const mode = os.ModeSetgid | 0o750
	fi, err := os.Stat(dir)
	if err != nil || fi.Mode()&(os.ModeSetgid|os.ModePerm) == mode {
		return err
	}
	// setgid is best effort, as for the spool directories: some sandboxes
	// forbid setting it.
	if err := os.Chmod(dir, mode); err != nil { //nolint:gosec // group read is the point
		return os.Chmod(dir, mode&^os.ModeSetgid) //nolint:gosec // as above
	}
	return nil
}

func (r *Reporter) prune(runs string) error {
	des, err := os.ReadDir(runs)
	if err != nil || len(des) <= r.keep {
		return err
	}
	type item struct {
		name string
		mod  int64
	}
	var items []item
	for _, de := range des {
		if !strings.HasSuffix(de.Name(), ".json") {
			continue
		}
		if fi, err := de.Info(); err == nil {
			items = append(items, item{de.Name(), fi.ModTime().UnixNano()})
		}
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].mod != items[j].mod {
			return items[i].mod > items[j].mod
		}
		return items[i].name > items[j].name
	})
	for i := r.keep; i < len(items); i++ {
		_ = os.Remove(filepath.Join(runs, items[i].name))
	}
	return nil
}
