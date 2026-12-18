package plugin

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
)

// ManifestName is the optional producer manifest file inside a run.
const ManifestName = "sealpost.json"

// MaxManifestBytes bounds the producer manifest.
const MaxManifestBytes = 1 << 20

var (
	// JobNameRE matches valid job names.
	JobNameRE = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
	// RunIDRE matches valid run ids.
	RunIDRE  = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
	labelKey = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,62}$`)
	sha256RE = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

// Manifest is a parsed producer manifest (docs/schemas/manifest.v1.schema.json).
type Manifest struct {
	Raw       json.RawMessage `json:"-"`
	Version   int             `json:"version"`
	CreatedAt string          `json:"created_at,omitempty"`
	Producer  *struct {
		Name    string `json:"name"`
		Version string `json:"version,omitempty"`
	} `json:"producer,omitempty"`
	Labels    map[string]string `json:"labels,omitempty"`
	Artifacts *[]ManifestEntry  `json:"artifacts,omitempty"`
}

// ManifestEntry lists one expected artifact.
type ManifestEntry struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256,omitempty"`
}

// ParseManifest strictly decodes and validates a producer manifest.
func ParseManifest(raw []byte) (*Manifest, error) {
	if len(raw) > MaxManifestBytes {
		return nil, fmt.Errorf("manifest larger than %d bytes", MaxManifestBytes)
	}
	var m Manifest
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&m); err != nil {
		return nil, fmt.Errorf("manifest: %w", err)
	}
	if dec.More() {
		return nil, fmt.Errorf("manifest: trailing data")
	}
	if m.Version != 1 {
		return nil, fmt.Errorf("manifest: unsupported version %d", m.Version)
	}
	if m.Producer != nil && (m.Producer.Name == "" || len(m.Producer.Name) > 128 || len(m.Producer.Version) > 128) {
		return nil, fmt.Errorf("manifest: invalid producer")
	}
	if len(m.Labels) > 32 {
		return nil, fmt.Errorf("manifest: too many labels")
	}
	for k, v := range m.Labels {
		if !labelKey.MatchString(k) || len(v) > 256 {
			return nil, fmt.Errorf("manifest: invalid label %q", k)
		}
	}
	if m.Artifacts != nil {
		seen := map[string]bool{}
		for _, a := range *m.Artifacts {
			if !ValidArtifactPath(a.Path) {
				return nil, fmt.Errorf("manifest: non-canonical artifact path %q", a.Path)
			}
			if a.SHA256 != "" && !sha256RE.MatchString(a.SHA256) {
				return nil, fmt.Errorf("manifest: bad sha256 for %q", a.Path)
			}
			if seen[a.Path] {
				return nil, fmt.Errorf("manifest: duplicate artifact %q", a.Path)
			}
			seen[a.Path] = true
		}
	}
	m.Raw = append(json.RawMessage(nil), raw...)
	return &m, nil
}

// ValidArtifactPath reports whether p is canonical: relative, "/"-separated,
// no empty, "." or ".." segments, no backslash or NUL, no trailing "/".
func ValidArtifactPath(p string) bool {
	if p == "" || len(p) > 4096 || strings.ContainsAny(p, "\\\x00") {
		return false
	}
	for _, seg := range strings.Split(p, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return false
		}
	}
	return true
}
