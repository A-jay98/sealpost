package spool

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"sort"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	"github.com/a-jay98/sealpost/plugin"
)

type entry struct {
	rel     string
	size    int64
	mode    fs.FileMode
	modTime time.Time
}

// run is a claimed run directory. Its tree was validated and listed at claim
// time; Walk reopens every file relative to a fresh directory fd.
type run struct {
	ref      plugin.RunRef
	dir      string
	manifest *plugin.Manifest
	entries  []entry
}

func (r *run) Ref() plugin.RunRef         { return r.ref }
func (r *run) Manifest() *plugin.Manifest { return r.manifest }

// scan opens dir without following symlinks, validates the tree (only
// regular files and directories, canonical names, readable and removable by
// us) and lists it.
func scan(ref plugin.RunRef, dir string) (*run, error) {
	fd, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, classify(dir, err)
	}
	root := os.NewFile(uintptr(fd), dir)
	defer root.Close()

	r := &run{ref: ref, dir: dir}
	if err := walkDir(root, "", r); err != nil {
		return nil, err
	}
	sort.Slice(r.entries, func(i, j int) bool { return r.entries[i].rel < r.entries[j].rel })

	// Manifest: a regular file named sealpost.json at the top level, not an artifact.
	for i, e := range r.entries {
		if e.rel != plugin.ManifestName {
			continue
		}
		raw, err := readSmall(fd, e.rel, plugin.MaxManifestBytes)
		if err != nil {
			return nil, plugin.Errorf(plugin.CodeSourceInvalid, "%s: %v", plugin.ManifestName, err)
		}
		if r.manifest, err = plugin.ParseManifest(raw); err != nil {
			return nil, plugin.Errorf(plugin.CodeSourceInvalid, "%v", err)
		}
		r.entries = append(r.entries[:i], r.entries[i+1:]...)
		break
	}
	return r, nil
}

func walkDir(d *os.File, prefix string, r *run) error {
	if err := unix.Faccessat(int(d.Fd()), ".", unix.R_OK|unix.W_OK|unix.X_OK, unix.AT_EACCESS); err != nil {
		return plugin.Errorf(plugin.CodePermissions, "directory %q is not readable and writable by the shipper", orRoot(prefix))
	}
	names, err := d.Readdirnames(-1)
	if err != nil {
		return classify(prefix, err)
	}
	for _, name := range names {
		rel := path.Join(prefix, name)
		if strings.ContainsRune(name, '\\') || !plugin.ValidArtifactPath(rel) {
			return plugin.Errorf(plugin.CodeSourceInvalid, "unsupported file name %q", rel)
		}
		fd, err := unix.Openat(int(d.Fd()), name, openFlags, 0)
		if err != nil {
			if errors.Is(err, unix.ELOOP) {
				return plugin.Errorf(plugin.CodeSourceInvalid, "%q is a symbolic link; links are not allowed", rel)
			}
			if errors.Is(err, unix.ENXIO) {
				return plugin.Errorf(plugin.CodeSourceInvalid, "%q is not a regular file or directory", rel)
			}
			return classify(rel, err)
		}
		f := os.NewFile(uintptr(fd), rel)
		fi, err := f.Stat()
		if err != nil {
			f.Close()
			return plugin.Errorf(plugin.CodeSourceIO, "%q: %v", rel, err)
		}
		switch {
		case fi.IsDir():
			err = walkDir(f, rel, r)
		case fi.Mode().IsRegular():
			if linked(fi) {
				err = plugin.Errorf(plugin.CodeSourceInvalid, "%q has several hard links; they are not allowed", rel)
				break
			}
			if aerr := unix.Faccessat(fd, "", unix.R_OK, unix.AT_EACCESS|unix.AT_EMPTY_PATH); aerr != nil && !errors.Is(aerr, unix.ENOSYS) && !errors.Is(aerr, unix.EINVAL) {
				err = plugin.Errorf(plugin.CodePermissions, "%q is not readable by the shipper", rel)
				break
			}
			r.entries = append(r.entries, entry{rel: rel, size: fi.Size(), mode: fi.Mode().Perm(), modTime: fi.ModTime()})
		default:
			err = plugin.Errorf(plugin.CodeSourceInvalid, "%q is not a regular file or directory", rel)
		}
		f.Close()
		if err != nil {
			return err
		}
	}
	return nil
}

func orRoot(p string) string {
	if p == "" {
		return "."
	}
	return p
}

func classify(what string, err error) error {
	switch {
	case errors.Is(err, unix.EACCES), errors.Is(err, unix.EPERM):
		return plugin.Errorf(plugin.CodePermissions, "%s: %v", what, err)
	case errors.Is(err, unix.ELOOP), errors.Is(err, unix.ENOTDIR):
		return plugin.Errorf(plugin.CodeSourceInvalid, "%s is not a plain directory: %v", what, err)
	}
	return plugin.Errorf(plugin.CodeSourceIO, "%s: %v", what, err)
}

func readSmall(dirfd int, rel string, limit int64) ([]byte, error) {
	fd, err := openBeneath(dirfd, rel)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(fd), rel)
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > limit {
		return nil, fmt.Errorf("larger than %d bytes", limit)
	}
	return b, nil
}

// Walk yields the artifacts in lexical order. The Open funcs are valid only
// while fn runs.
func (r *run) Walk(ctx context.Context, fn func(plugin.Artifact) error) error {
	fd, err := unix.Open(r.dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return classify(r.dir, err)
	}
	defer unix.Close(fd)
	for _, e := range r.entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		e := e
		a := plugin.Artifact{
			Path: e.rel, Size: e.size, Mode: e.mode, ModTime: e.modTime,
			Open: func() (io.ReadCloser, error) { return openArtifact(fd, e) },
		}
		if err := fn(a); err != nil {
			return err
		}
	}
	return nil
}

func openArtifact(dirfd int, e entry) (io.ReadCloser, error) {
	fd, err := openBeneath(dirfd, e.rel)
	if err != nil {
		return nil, classify(e.rel, err)
	}
	f := os.NewFile(uintptr(fd), e.rel)
	fi, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, plugin.Errorf(plugin.CodeSourceIO, "%q: %v", e.rel, err)
	}
	if !fi.Mode().IsRegular() || fi.Size() != e.size || !fi.ModTime().Equal(e.modTime) {
		f.Close()
		return nil, plugin.Errorf(plugin.CodeModified, "%q changed after the run was claimed", e.rel)
	}
	return &guardReader{f: f, e: e}, nil
}

// guardReader reports "modified" instead of EOF when the file does not match
// what was listed at claim time.
type guardReader struct {
	f    *os.File
	e    entry
	read int64
}

func (g *guardReader) Read(p []byte) (int, error) {
	n, err := g.f.Read(p)
	g.read += int64(n)
	if g.read > g.e.size {
		return n, plugin.Errorf(plugin.CodeModified, "%q grew while being read", g.e.rel)
	}
	if err == io.EOF {
		fi, serr := g.f.Stat()
		if serr != nil {
			return n, plugin.Errorf(plugin.CodeSourceIO, "%q: %v", g.e.rel, serr)
		}
		if g.read != g.e.size || fi.Size() != g.e.size || !fi.ModTime().Equal(g.e.modTime) {
			return n, plugin.Errorf(plugin.CodeModified, "%q changed while being read", g.e.rel)
		}
	}
	return n, err
}

func (g *guardReader) Close() error { return g.f.Close() }
