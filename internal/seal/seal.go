// Package seal turns a run into one sealed object and back:
//
//	artifacts -> tar -> zstd -> age -> sha256 tee -> writer
//
// The tar holds sealpost/manifest.json (optional), data/<artifact>... in
// lexical order and sealpost/seal.json last. Everything streams; nothing
// shells out.
package seal

import (
	"archive/tar"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"time"

	"filippo.io/age"
	"github.com/klauspost/compress/zstd"

	"github.com/a-jay98/sealpost/plugin"
)

// Format is the sealed object format identifier.
const Format = "sealpost/v1"

// Tar entry names.
const (
	ManifestEntry = "sealpost/manifest.json"
	SealEntry     = "sealpost/seal.json"
	DataPrefix    = "data/"
)

// Manifest is sealpost/seal.json (docs/schemas/seal.v1.schema.json).
type Manifest struct {
	Version   int            `json:"version"`
	Format    string         `json:"format"`
	Job       string         `json:"job"`
	Run       string         `json:"run"`
	SealedAt  string         `json:"sealed_at"`
	Tool      string         `json:"tool"`
	Artifacts []ArtifactInfo `json:"artifacts"`
}

// ArtifactInfo describes one sealed artifact.
type ArtifactInfo struct {
	Path   string `json:"path"`
	Bytes  int64  `json:"bytes"`
	SHA256 string `json:"sha256"`
	Mode   string `json:"mode"`
}

// Options configure Seal.
type Options struct {
	Job, Run      string
	Recipients    []age.Recipient
	ZstdLevel     int   // 1..22, default 3
	MaxPlainBytes int64 // 0 = unlimited
	Tool          string
	Now           func() time.Time
}

// Result describes a sealed object.
type Result struct {
	Bytes  int64
	SHA256 [32]byte
	Plain  plugin.PlainInfo
	Seal   *Manifest
}

// Seal streams run into w. Errors are *plugin.RunError values.
func Seal(ctx context.Context, run plugin.Run, w io.Writer, o Options) (*Result, error) {
	if len(o.Recipients) == 0 {
		return nil, plugin.Errorf(plugin.CodeInternal, "no recipients")
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.ZstdLevel == 0 {
		o.ZstdLevel = 3
	}
	now := o.Now().UTC().Truncate(time.Second)

	ww := &tee{w: w, h: sha256.New()}
	ae, err := age.Encrypt(ww, o.Recipients...)
	if err != nil {
		return nil, plugin.Errorf(plugin.CodeSeal, "age: %v", err)
	}
	zw, err := zstd.NewWriter(ae, zstd.WithEncoderLevel(zstd.EncoderLevelFromZstd(o.ZstdLevel)), zstd.WithEncoderConcurrency(2))
	if err != nil {
		return nil, plugin.Errorf(plugin.CodeSeal, "zstd: %v", err)
	}
	tw := tar.NewWriter(zw)
	defer zw.Close() // releases encoder goroutines on early return

	sm := &Manifest{Version: 1, Format: Format, Job: o.Job, Run: o.Run, SealedAt: now.Format(time.RFC3339), Tool: o.Tool, Artifacts: []ArtifactInfo{}}
	var plain int64
	var prev string

	fail := func(err error) (*Result, error) {
		var re *plugin.RunError
		switch {
		case errors.As(err, &re):
			return nil, re
		case ww.err != nil:
			return nil, plugin.Errorf(plugin.CodeSeal, "write sealed object: %v", ww.err)
		case ctx.Err() != nil:
			return nil, ctx.Err()
		default:
			return nil, plugin.Errorf(plugin.CodeSeal, "%v", err)
		}
	}

	if m := run.Manifest(); m != nil {
		if err := putFile(tw, ManifestEntry, m.Raw, 0o644, now); err != nil {
			return fail(err)
		}
	}

	err = run.Walk(ctx, func(a plugin.Artifact) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !plugin.ValidArtifactPath(a.Path) {
			return plugin.Errorf(plugin.CodeSourceInvalid, "invalid artifact path %q", a.Path)
		}
		if a.Path <= prev {
			return plugin.Errorf(plugin.CodeInternal, "artifacts not in strictly increasing order at %q", a.Path)
		}
		prev = a.Path
		plain += a.Size
		if o.MaxPlainBytes > 0 && plain > o.MaxPlainBytes {
			return plugin.Errorf(plugin.CodeTooLarge, "run exceeds max_plain_bytes (%d)", o.MaxPlainBytes)
		}
		perm := a.Mode.Perm()
		hdr := &tar.Header{
			Typeflag: tar.TypeReg, Name: DataPrefix + a.Path, Size: a.Size,
			Mode: int64(perm), ModTime: a.ModTime.UTC().Truncate(time.Second), Format: tar.FormatPAX,
		}
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}
		rc, err := a.Open()
		if err != nil {
			return asSource(err)
		}
		defer rc.Close()
		h := sha256.New()
		tr := &trackReader{r: rc}
		n, err := io.Copy(tw, io.TeeReader(tr, h))
		if err != nil {
			switch {
			case tr.err != nil:
				return asSource(tr.err)
			case errors.Is(err, tar.ErrWriteTooLong):
				return plugin.Errorf(plugin.CodeModified, "%s grew while being read", a.Path)
			}
			return err
		}
		if n != a.Size {
			return plugin.Errorf(plugin.CodeModified, "%s changed size while being read", a.Path)
		}
		sm.Artifacts = append(sm.Artifacts, ArtifactInfo{Path: a.Path, Bytes: n, SHA256: hex.EncodeToString(h.Sum(nil)), Mode: fmt.Sprintf("%04o", perm)})
		return nil
	})
	if err != nil {
		return fail(err)
	}
	if err := checkManifest(run.Manifest(), sm.Artifacts); err != nil {
		return nil, err
	}

	js, _ := json.Marshal(sm)
	if err := putFile(tw, SealEntry, js, 0o644, now); err != nil {
		return fail(err)
	}
	if err := tw.Close(); err != nil {
		return fail(err)
	}
	if err := zw.Close(); err != nil {
		return fail(err)
	}
	if err := ae.Close(); err != nil {
		return fail(err)
	}
	res := &Result{Bytes: ww.n, Plain: plugin.PlainInfo{Artifacts: len(sm.Artifacts), Bytes: plain}, Seal: sm}
	copy(res.SHA256[:], ww.h.Sum(nil))
	return res, nil
}

func putFile(tw *tar.Writer, name string, b []byte, mode int64, t time.Time) error {
	if err := tw.WriteHeader(&tar.Header{Typeflag: tar.TypeReg, Name: name, Size: int64(len(b)), Mode: mode, ModTime: t, Format: tar.FormatPAX}); err != nil {
		return err
	}
	_, err := tw.Write(b)
	return err
}

// checkManifest enforces "the run contains exactly the artifacts listed by the
// producer manifest, with matching hashes where given".
func checkManifest(m *plugin.Manifest, got []ArtifactInfo) error {
	if m == nil || m.Artifacts == nil {
		return nil
	}
	want := map[string]string{}
	for _, e := range *m.Artifacts {
		want[e.Path] = e.SHA256
	}
	for _, a := range got {
		sum, ok := want[a.Path]
		if !ok {
			return plugin.Errorf(plugin.CodeSourceInvalid, "artifact %q is not listed in the producer manifest", a.Path)
		}
		if sum != "" && sum != a.SHA256 {
			return plugin.Errorf(plugin.CodeSourceInvalid, "artifact %q does not match the sha256 in the producer manifest", a.Path)
		}
		delete(want, a.Path)
	}
	for p := range want {
		return plugin.Errorf(plugin.CodeSourceInvalid, "artifact %q listed in the producer manifest is missing", p)
	}
	return nil
}

func asSource(err error) error {
	var re *plugin.RunError
	if errors.As(err, &re) {
		return re
	}
	return plugin.Errorf(plugin.CodeSourceIO, "%v", err)
}

// tee counts and hashes everything written, and remembers the first error.
type tee struct {
	w   io.Writer
	h   hash.Hash
	n   int64
	err error
}

func (t *tee) Write(p []byte) (int, error) {
	n, err := t.w.Write(p)
	t.h.Write(p[:n])
	t.n += int64(n)
	if err != nil && t.err == nil {
		t.err = err
	}
	return n, err
}

// trackReader remembers a non-EOF read error so it can be told apart from
// write errors.
type trackReader struct {
	r   io.Reader
	err error
}

func (t *trackReader) Read(p []byte) (int, error) {
	n, err := t.r.Read(p)
	if err != nil && err != io.EOF {
		t.err = err
	}
	return n, err
}
