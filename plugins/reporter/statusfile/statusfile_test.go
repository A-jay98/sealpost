//go:build unix

package statusfile

import (
	"context"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/a-jay98/sealpost/plugin"
)

// Producers read status through the job's group, whatever the shipper's umask.
func TestReportIsGroupReadableUnderStrictUmask(t *testing.T) {
	old := syscall.Umask(0o077)
	defer syscall.Umask(old)

	spool := t.TempDir()
	r, err := New("status", nil, plugin.Deps{SpoolDir: spool})
	if err != nil {
		t.Fatal(err)
	}
	ev := plugin.Event{Record: &plugin.RunRecord{Job: "app", Run: "r1"}}
	if err := r.Report(context.Background(), ev); err != nil {
		t.Fatal(err)
	}
	runs := filepath.Join(spool, "app", "status", "runs")
	for path, mode := range map[string]os.FileMode{runs: 0o750, filepath.Join(runs, "r1.json"): 0o640} {
		fi, err := os.Stat(path)
		if err != nil || fi.Mode().Perm() != mode {
			t.Fatalf("%s: %v, %v", path, fi, err)
		}
	}
}
