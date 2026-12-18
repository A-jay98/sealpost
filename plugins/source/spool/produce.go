package spool

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"

	"github.com/a-jay98/sealpost/plugin"
)

// ProduceOptions configure Produce.
type ProduceOptions struct {
	SpoolDir string
	Job      string
	RunID    string // default: <UTC timestamp>-<4 random hex>
	Cmd      []string
	Stdout   io.Writer
	Stderr   io.Writer
}

// Produce runs Cmd with $SEALPOST_OUT pointing at a fresh incoming/<run>/,
// enforces the producer contract on the result (group-accessible modes, no
// links) and commits it by renaming it into ready/. On any failure the
// partial run is deleted. It returns the run id.
func Produce(ctx context.Context, o ProduceOptions) (string, error) {
	if !plugin.JobNameRE.MatchString(o.Job) {
		return "", fmt.Errorf("invalid job name %q", o.Job)
	}
	if len(o.Cmd) == 0 {
		return "", fmt.Errorf("no command given")
	}
	id := o.RunID
	if id == "" {
		var r [2]byte
		_, _ = rand.Read(r[:])
		id = time.Now().UTC().Format("20060102T150405Z") + "-" + hex.EncodeToString(r[:])
	}
	if !plugin.RunIDRE.MatchString(id) {
		return "", fmt.Errorf("invalid run id %q", id)
	}
	s := &Source{job: o.Job, root: filepath.Join(o.SpoolDir, o.Job)}
	if err := s.Ensure(); err != nil {
		return "", err
	}
	for _, p := range []string{
		filepath.Join(s.Dir(Incoming), id), filepath.Join(s.Dir(Ready), id), filepath.Join(s.Dir(Work), id),
		filepath.Join(s.Dir(Failed), id), filepath.Join(s.Dir(Done), id), filepath.Join(s.Dir(Status), "runs", id+".json"),
	} {
		if _, err := os.Lstat(p); err == nil {
			return "", fmt.Errorf("run id %q was already used", id)
		}
	}

	old := syscall.Umask(0o007)
	defer syscall.Umask(old)

	out := filepath.Join(s.Dir(Incoming), id)
	if err := os.Mkdir(out, 0o770); err != nil {
		return "", err
	}
	committed := false
	defer func() {
		if !committed {
			_ = os.RemoveAll(out)
		}
	}()
	_ = os.Chmod(out, 0o770|fs.ModeSetgid) // keep the job group on everything below

	cmd := exec.CommandContext(ctx, o.Cmd[0], o.Cmd[1:]...)
	cmd.Env = append(os.Environ(), "SEALPOST_OUT="+out)
	cmd.Stdout, cmd.Stderr, cmd.Stdin = o.Stdout, o.Stderr, nil
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("%s: %w", o.Cmd[0], err)
	}
	if err := enforceModes(out); err != nil {
		return "", err
	}
	if err := os.Rename(out, filepath.Join(s.Dir(Ready), id)); err != nil {
		return "", err
	}
	committed = true
	return id, nil
}

// enforceModes makes directories group rwx and files group r, and rejects
// anything that is neither.
func enforceModes(root string) error {
	return filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		fi, err := d.Info()
		if err != nil {
			return err
		}
		switch {
		case fi.IsDir():
			return os.Chmod(p, fi.Mode()&(fs.ModePerm|fs.ModeSetgid)|0o070)
		case fi.Mode().IsRegular():
			if linked(fi) {
				rel, _ := filepath.Rel(root, p)
				return fmt.Errorf("%q has several hard links", rel)
			}
			return os.Chmod(p, fi.Mode().Perm()|0o040)
		}
		rel, _ := filepath.Rel(root, p)
		return fmt.Errorf("%q is not a regular file or directory", rel)
	})
}
