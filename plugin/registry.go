package plugin

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
)

// Factory builders. name is the config instance name (the job name for
// sources). cfg is the raw "settings" object: decode it with DecodeSettings.
type (
	SourceFactory   func(name string, cfg json.RawMessage, d Deps) (Source, error)
	SinkFactory     func(name string, cfg json.RawMessage, d Deps) (Sink, error)
	ReporterFactory func(name string, cfg json.RawMessage, d Deps) (Reporter, error)
)

var (
	mu        sync.RWMutex
	sources   = map[string]SourceFactory{}
	sinks     = map[string]SinkFactory{}
	reporters = map[string]ReporterFactory{}
)

func register[F any](m map[string]F, kind, typ string, f F) {
	mu.Lock()
	defer mu.Unlock()
	if _, dup := m[typ]; dup {
		panic(fmt.Sprintf("plugin: %s type %q registered twice", kind, typ))
	}
	m[typ] = f
}

func lookup[F any](m map[string]F, kind, typ string) (F, error) {
	mu.RLock()
	defer mu.RUnlock()
	f, ok := m[typ]
	if !ok {
		return f, fmt.Errorf("unknown %s type %q", kind, typ)
	}
	return f, nil
}

// RegisterSource registers a source type. Call it from init().
func RegisterSource(typ string, f SourceFactory) { register(sources, "source", typ, f) }

// RegisterSink registers a sink type. Call it from init().
func RegisterSink(typ string, f SinkFactory) { register(sinks, "sink", typ, f) }

// RegisterReporter registers a reporter type. Call it from init().
func RegisterReporter(typ string, f ReporterFactory) { register(reporters, "reporter", typ, f) }

// NewSource instantiates a registered source.
func NewSource(typ, name string, cfg json.RawMessage, d Deps) (Source, error) {
	f, err := lookup(sources, "source", typ)
	if err != nil {
		return nil, err
	}
	return f(name, cfg, d)
}

// NewSink instantiates a registered sink.
func NewSink(typ, name string, cfg json.RawMessage, d Deps) (Sink, error) {
	f, err := lookup(sinks, "sink", typ)
	if err != nil {
		return nil, err
	}
	return f(name, cfg, d)
}

// NewReporter instantiates a registered reporter.
func NewReporter(typ, name string, cfg json.RawMessage, d Deps) (Reporter, error) {
	f, err := lookup(reporters, "reporter", typ)
	if err != nil {
		return nil, err
	}
	return f(name, cfg, d)
}

// Known reports whether a type is registered ("source", "sink" or "reporter").
func Known(kind, typ string) bool {
	mu.RLock()
	defer mu.RUnlock()
	switch kind {
	case "source":
		_, ok := sources[typ]
		return ok
	case "sink":
		_, ok := sinks[typ]
		return ok
	case "reporter":
		_, ok := reporters[typ]
		return ok
	}
	return false
}

// DecodeSettings strictly decodes plugin settings into v. Empty settings are
// treated as an empty object.
func DecodeSettings(cfg json.RawMessage, v any) error {
	if len(strings.TrimSpace(string(cfg))) == 0 {
		cfg = json.RawMessage("{}")
	}
	dec := json.NewDecoder(strings.NewReader(string(cfg)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return fmt.Errorf("settings: %w", err)
	}
	return nil
}

// ---- Secrets and shared clients ---------------------------------------------

// SecretResolver reads secrets named by "*_file" settings.
//
// A setting is a path that may contain ${CREDENTIALS_DIRECTORY}, which expands
// to Dir; a bare name without "/" is resolved inside Dir. Trailing newlines
// are trimmed.
type SecretResolver struct{ Dir string }

// SecretsFromEnv uses $CREDENTIALS_DIRECTORY.
func SecretsFromEnv() SecretResolver {
	return SecretResolver{Dir: os.Getenv("CREDENTIALS_DIRECTORY")}
}

// Path resolves a setting to a file path.
func (s SecretResolver) Path(setting string) (string, error) {
	if setting == "" {
		return "", fmt.Errorf("empty secret file setting")
	}
	p := setting
	if strings.Contains(p, "${CREDENTIALS_DIRECTORY}") {
		if s.Dir == "" {
			return "", fmt.Errorf("%q needs CREDENTIALS_DIRECTORY, which is not set", setting)
		}
		p = strings.ReplaceAll(p, "${CREDENTIALS_DIRECTORY}", s.Dir)
	} else if !strings.Contains(p, "/") {
		if s.Dir == "" {
			return "", fmt.Errorf("bare name %q needs CREDENTIALS_DIRECTORY, which is not set", setting)
		}
		p = s.Dir + "/" + p
	}
	return p, nil
}

// ReadFile returns the secret content.
func (s SecretResolver) ReadFile(setting string) ([]byte, error) {
	p, err := s.Path(setting)
	if err != nil {
		return nil, err
	}
	b, err := os.ReadFile(p)
	if err != nil {
		return nil, err
	}
	return []byte(strings.TrimRight(string(b), "\r\n")), nil
}

// ClientPool shares one client per key between plugins (for example one bot
// client for a sink and a reporter that use the same credential).
type ClientPool struct {
	mu sync.Mutex
	m  map[string]any
}

// Get returns the client for key, creating it once with newFn.
func (p *ClientPool) Get(key string, newFn func() (any, error)) (any, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if c, ok := p.m[key]; ok {
		return c, nil
	}
	c, err := newFn()
	if err != nil {
		return nil, err
	}
	if p.m == nil {
		p.m = map[string]any{}
	}
	p.m[key] = c
	return c, nil
}
