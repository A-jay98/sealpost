// Package config loads and validates the sealpost JSON configuration.
package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"

	"filippo.io/age"

	"github.com/a-jay98/sealpost/plugin"
)

// Defaults.
const (
	DefaultZstdLevel   = 3
	DefaultMaxAttempts = 5
	DefaultBackoff     = time.Hour
)

var nameRE = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)

// Config is the top-level configuration (version 1).
type Config struct {
	Version   int               `json:"version"`
	Instance  string            `json:"instance"`
	StateDir  string            `json:"state_dir"`
	SpoolDir  string            `json:"spool_dir"`
	Sinks     map[string]Plugin `json:"sinks"`
	Reporters map[string]Plugin `json:"reporters"`
	Jobs      map[string]Job    `json:"jobs"`
}

// Plugin selects a plugin type and carries its raw settings.
type Plugin struct {
	Type     string          `json:"type"`
	Settings json.RawMessage `json:"settings"`
}

// Job is one configured backup.
type Job struct {
	Source     Plugin   `json:"source"`
	Recipients []string `json:"recipients"`
	// RecipientsFile names a file of further recipients, read each time a run
	// is sealed (same rules as "*_file" settings), so the keys need not appear
	// in the config.
	RecipientsFile string   `json:"recipients_file"`
	Sinks          []string `json:"sinks"`
	OptionalSinks  []string `json:"optional_sinks"`
	Reporters      []string `json:"reporters"`
	ZstdLevel      int      `json:"zstd_level"`
	MaxPlainBytes  int64    `json:"max_plain_bytes"`
	Retry          Retry    `json:"retry"`
}

// Retry controls automatic retries of a failed run.
type Retry struct {
	MaxAttempts int      `json:"max_attempts"`
	Backoff     Duration `json:"backoff"`
}

// Duration is a JSON string such as "1h30m".
type Duration time.Duration

func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("duration must be a string like \"1h\": %w", err)
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	*d = Duration(v)
	return nil
}

// D converts to a time.Duration.
func (d Duration) D() time.Duration { return time.Duration(d) }

func (d Duration) MarshalJSON() ([]byte, error) { return json.Marshal(time.Duration(d).String()) }

// Load reads, defaults and validates a config file.
func Load(path string) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	c, err := Parse(b)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return c, nil
}

// Parse decodes (rejecting unknown fields), defaults and validates a config.
func Parse(b []byte) (*Config, error) {
	var c Config
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return nil, err
	}
	if dec.More() {
		return nil, fmt.Errorf("trailing data after config")
	}
	if err := c.finish(); err != nil {
		return nil, err
	}
	return &c, nil
}

func (c *Config) finish() error {
	if c.Version != 1 {
		return fmt.Errorf("unsupported config version %d (want 1)", c.Version)
	}
	if c.Instance == "" {
		h, err := os.Hostname()
		if err != nil || h == "" {
			h = "sealpost"
		}
		c.Instance = h
	}
	for name, p := range map[string]string{"state_dir": c.StateDir, "spool_dir": c.SpoolDir} {
		if p == "" {
			if name == "state_dir" {
				return fmt.Errorf("state_dir is required")
			}
			continue
		}
		if !filepath.IsAbs(p) {
			return fmt.Errorf("%s must be an absolute path", name)
		}
	}
	for n, s := range c.Sinks {
		if err := checkPlugin("sink", n, &s); err != nil {
			return err
		}
		c.Sinks[n] = s
	}
	for n, r := range c.Reporters {
		if err := checkPlugin("reporter", n, &r); err != nil {
			return err
		}
		c.Reporters[n] = r
	}
	for _, name := range c.JobNames() {
		j := c.Jobs[name]
		if !nameRE.MatchString(name) {
			return fmt.Errorf("job %q: invalid name", name)
		}
		if err := c.finishJob(name, &j); err != nil {
			return fmt.Errorf("job %q: %w", name, err)
		}
		c.Jobs[name] = j
	}
	return nil
}

func checkPlugin(kind, name string, p *Plugin) error {
	if !nameRE.MatchString(name) {
		return fmt.Errorf("%s %q: invalid name", kind, name)
	}
	if !plugin.Known(kind, p.Type) {
		return fmt.Errorf("%s %q: unknown type %q", kind, name, p.Type)
	}
	if len(p.Settings) == 0 || string(p.Settings) == "null" {
		p.Settings = json.RawMessage("{}")
	}
	return nil
}

func (c *Config) finishJob(name string, j *Job) error {
	if j.Source.Type == "" {
		j.Source.Type = "spool"
	}
	if !plugin.Known("source", j.Source.Type) {
		return fmt.Errorf("unknown source type %q", j.Source.Type)
	}
	if len(j.Source.Settings) == 0 || string(j.Source.Settings) == "null" {
		j.Source.Settings = json.RawMessage("{}")
	}
	if j.Source.Type == "spool" && c.SpoolDir == "" {
		return fmt.Errorf("spool source needs spool_dir")
	}
	if len(j.Recipients) == 0 && j.RecipientsFile == "" {
		return fmt.Errorf("at least one age recipient or a recipients_file is required")
	}
	for _, r := range j.Recipients {
		if _, err := ParseRecipient(r); err != nil {
			return fmt.Errorf("recipient %q: %w", r, err)
		}
	}
	if len(j.Sinks) == 0 {
		return fmt.Errorf("at least one required sink is needed")
	}
	for _, s := range slices.Concat(j.Sinks, j.OptionalSinks) {
		if _, ok := c.Sinks[s]; !ok {
			return fmt.Errorf("unknown sink %q", s)
		}
	}
	if d := dup(slices.Concat(j.Sinks, j.OptionalSinks)); d != "" {
		return fmt.Errorf("sink %q listed twice", d)
	}
	for _, r := range j.Reporters {
		if _, ok := c.Reporters[r]; !ok {
			return fmt.Errorf("unknown reporter %q", r)
		}
	}
	if d := dup(j.Reporters); d != "" {
		return fmt.Errorf("reporter %q listed twice", d)
	}
	if j.ZstdLevel == 0 {
		j.ZstdLevel = DefaultZstdLevel
	}
	if j.ZstdLevel < 1 || j.ZstdLevel > 22 {
		return fmt.Errorf("zstd_level must be 1..22")
	}
	if j.MaxPlainBytes < 0 {
		return fmt.Errorf("max_plain_bytes must not be negative")
	}
	if j.Retry.MaxAttempts == 0 {
		j.Retry.MaxAttempts = DefaultMaxAttempts
	}
	if j.Retry.MaxAttempts < 1 {
		return fmt.Errorf("retry.max_attempts must be at least 1")
	}
	if j.Retry.Backoff == 0 {
		j.Retry.Backoff = Duration(DefaultBackoff)
	}
	if j.Retry.Backoff < 0 {
		return fmt.Errorf("retry.backoff must not be negative")
	}
	return nil
}

func dup(s []string) string {
	seen := map[string]bool{}
	for _, v := range s {
		if seen[v] {
			return v
		}
		seen[v] = true
	}
	return ""
}

// JobNames returns the job names in sorted order.
func (c *Config) JobNames() []string {
	n := make([]string, 0, len(c.Jobs))
	for k := range c.Jobs {
		n = append(n, k)
	}
	sort.Strings(n)
	return n
}

// ParseRecipient parses an age recipient: a classic X25519 `age1...` key or a
// hybrid post-quantum `age1pq1...` key.
func ParseRecipient(s string) (age.Recipient, error) {
	if strings.HasPrefix(s, "age1pq1") {
		return age.ParseHybridRecipient(s)
	}
	return age.ParseX25519Recipient(s)
}

// ParseRecipientsFile parses a recipients file: one recipient per line, as
// accepted by ParseRecipient, with blank lines and `#` comments ignored. A
// file without any recipient is an error, so a run is never sealed to fewer
// keys than intended.
func ParseRecipientsFile(b []byte) ([]string, error) {
	var out []string
	for i, line := range strings.Split(string(b), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if _, err := ParseRecipient(line); err != nil {
			return nil, fmt.Errorf("line %d: %w", i+1, err)
		}
		out = append(out, line)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no recipients")
	}
	return out, nil
}
