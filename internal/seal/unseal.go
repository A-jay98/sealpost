package seal

import (
	"archive/tar"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"strings"

	"filippo.io/age"
	"github.com/klauspost/compress/zstd"

	"github.com/a-jay98/sealpost/plugin"
)

const maxMetaBytes = 64 << 20

// Unsealed describes an extracted sealed object.
type Unsealed struct {
	Seal             *Manifest
	ProducerManifest *plugin.Manifest // nil if the producer wrote none
}

// Unseal decrypts, decompresses and extracts a sealed object into the existing
// directory out, then verifies every artifact against sealpost/seal.json. The
// whole input is consumed to EOF so that truncation is always detected. On error
// out may hold partial output; the caller discards it.
func Unseal(r io.Reader, ids []age.Identity, out string) (*Unsealed, error) {
	ar, err := age.Decrypt(r, ids...)
	if err != nil {
		return nil, fmt.Errorf("decrypt: %w", err)
	}
	zr, err := zstd.NewReader(ar, zstd.WithDecoderConcurrency(1))
	if err != nil {
		return nil, fmt.Errorf("zstd: %w", err)
	}
	defer zr.Close()
	root, err := os.OpenRoot(out)
	if err != nil {
		return nil, err
	}
	defer root.Close()

	tr := tar.NewReader(zr)
	res := &Unsealed{}
	got := map[string]ArtifactInfo{}
	var manifestRaw []byte
	var sealM *Manifest
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read archive: %w", err)
		}
		if sealM != nil {
			return nil, errors.New("archive: entries after sealpost/seal.json")
		}
		if hdr.Typeflag != tar.TypeReg {
			return nil, fmt.Errorf("archive: %q is not a regular file", hdr.Name)
		}
		switch {
		case hdr.Name == ManifestEntry:
			if manifestRaw != nil || len(got) > 0 {
				return nil, errors.New("archive: misplaced producer manifest")
			}
			if manifestRaw, err = readLimited(tr, hdr.Size, plugin.MaxManifestBytes); err != nil {
				return nil, err
			}
		case hdr.Name == SealEntry:
			b, err := readLimited(tr, hdr.Size, maxMetaBytes)
			if err != nil {
				return nil, err
			}
			sealM = &Manifest{}
			dec := json.NewDecoder(bytes.NewReader(b))
			dec.DisallowUnknownFields()
			if err := dec.Decode(sealM); err != nil {
				return nil, fmt.Errorf("seal.json: %w", err)
			}
		case strings.HasPrefix(hdr.Name, DataPrefix):
			p := strings.TrimPrefix(hdr.Name, DataPrefix)
			if !plugin.ValidArtifactPath(p) {
				return nil, fmt.Errorf("archive: unsafe path %q", hdr.Name)
			}
			if _, dup := got[p]; dup {
				return nil, fmt.Errorf("archive: duplicate entry %q", hdr.Name)
			}
			info, err := extract(root, p, hdr, tr)
			if err != nil {
				return nil, err
			}
			got[p] = info
		default:
			return nil, fmt.Errorf("archive: unexpected entry %q", hdr.Name)
		}
	}
	if sealM == nil {
		return nil, errors.New("archive: sealpost/seal.json missing (truncated or foreign object)")
	}
	// Consume the rest so the age stream's final chunk is authenticated.
	if _, err := io.Copy(io.Discard, zr); err != nil {
		return nil, fmt.Errorf("read stream: %w", err)
	}
	if err := verify(sealM, got); err != nil {
		return nil, err
	}
	if manifestRaw != nil {
		if res.ProducerManifest, err = plugin.ParseManifest(manifestRaw); err != nil {
			return nil, err
		}
		if err := checkManifest(res.ProducerManifest, sealM.Artifacts); err != nil {
			return nil, err
		}
	}
	res.Seal = sealM
	return res, nil
}

func readLimited(r io.Reader, size, limit int64) ([]byte, error) {
	if size > limit {
		return nil, fmt.Errorf("archive: metadata entry too large (%d bytes)", size)
	}
	return io.ReadAll(io.LimitReader(r, size))
}

func extract(root *os.Root, p string, hdr *tar.Header, r io.Reader) (ArtifactInfo, error) {
	if dir := path.Dir(p); dir != "." {
		if err := root.MkdirAll(dir, 0o755); err != nil {
			return ArtifactInfo{}, fmt.Errorf("extract %q: %w", p, err)
		}
	}
	f, err := root.OpenFile(p, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return ArtifactInfo{}, fmt.Errorf("extract %q: %w", p, err)
	}
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(f, h), r)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return ArtifactInfo{}, fmt.Errorf("extract %q: %w", p, err)
	}
	if n != hdr.Size {
		return ArtifactInfo{}, fmt.Errorf("extract %q: short entry", p)
	}
	perm := fs.FileMode(hdr.Mode).Perm()
	if err := root.Chmod(p, perm); err != nil {
		return ArtifactInfo{}, err
	}
	return ArtifactInfo{Path: p, Bytes: n, SHA256: hex.EncodeToString(h.Sum(nil)), Mode: fmt.Sprintf("%04o", perm)}, nil
}

func verify(m *Manifest, got map[string]ArtifactInfo) error {
	if m.Version != 1 || m.Format != Format {
		return fmt.Errorf("unsupported seal format %q version %d", m.Format, m.Version)
	}
	if len(m.Artifacts) != len(got) {
		return fmt.Errorf("seal.json lists %d artifacts, archive holds %d", len(m.Artifacts), len(got))
	}
	for _, a := range m.Artifacts {
		g, ok := got[a.Path]
		if !ok {
			return fmt.Errorf("artifact %q listed in seal.json is missing from the archive", a.Path)
		}
		if g.Bytes != a.Bytes || g.SHA256 != a.SHA256 || g.Mode != a.Mode {
			return fmt.Errorf("artifact %q does not match seal.json", a.Path)
		}
	}
	return nil
}
