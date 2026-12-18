package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"filippo.io/age"

	"github.com/a-jay98/sealpost/internal/config"
	"github.com/a-jay98/sealpost/internal/seal"
	"github.com/a-jay98/sealpost/plugin"
)

type multiFlag []string

func (m *multiFlag) String() string     { return strings.Join(*m, ",") }
func (m *multiFlag) Set(v string) error { *m = append(*m, v); return nil }

type sinkFlags struct {
	config, sinkName, sinkType string
	sets                       multiFlag
}

func (s *sinkFlags) register(fs *flag.FlagSet) {
	fs.StringVar(&s.config, "config", os.Getenv("SEALPOST_CONFIG"), "config file to take the sink from (with --sink-name)")
	fs.StringVar(&s.sinkName, "sink-name", "", "name of a sink in --config")
	fs.StringVar(&s.sinkType, "sink", "", "sink type, built from --set settings (no config needed)")
	fs.Var(&s.sets, "set", "sink setting key=value (repeatable; a value that parses as non-string JSON such as 123 or true is typed, write \"123\" with quotes to force a string)")
}

// build instantiates the sink. The returned cleanup removes its temp state.
func (s *sinkFlags) build(stderr io.Writer) (plugin.Sink, string, func(), error) {
	typ, settings, spool := s.sinkType, json.RawMessage(nil), ""
	switch {
	case s.sinkName != "":
		if s.config == "" {
			return nil, "", nil, errors.New("--sink-name needs --config")
		}
		cfg, err := config.Load(s.config)
		if err != nil {
			return nil, "", nil, err
		}
		p, ok := cfg.Sinks[s.sinkName]
		if !ok {
			return nil, "", nil, fmt.Errorf("no sink %q in %s", s.sinkName, s.config)
		}
		typ, settings, spool = p.Type, p.Settings, cfg.SpoolDir
	case typ != "":
		m := map[string]any{}
		for _, kv := range s.sets {
			k, v, ok := strings.Cut(kv, "=")
			if !ok || k == "" {
				return nil, "", nil, fmt.Errorf("--set %q: want key=value", kv)
			}
			var parsed any
			if err := json.Unmarshal([]byte(v), &parsed); err != nil {
				parsed = v
			} else if _, isStr := parsed.(string); isStr {
				parsed = v
			}
			m[k] = parsed
		}
		settings, _ = json.Marshal(m)
	default:
		return nil, "", nil, errors.New("give --sink <type> [--set k=v ...] or --config F --sink-name N")
	}
	tmp, err := os.MkdirTemp("", "sealpost-restore-")
	if err != nil {
		return nil, "", nil, err
	}
	cleanup := func() { _ = os.RemoveAll(tmp) }
	sink, err := plugin.NewSink(typ, "restore", settings, plugin.Deps{
		Logger: logger(stderr), Secrets: plugin.SecretsFromEnv(), Clients: &plugin.ClientPool{}, State: tmp, SpoolDir: spool,
	})
	if err != nil {
		cleanup()
		return nil, "", nil, err
	}
	return sink, typ, cleanup, nil
}

// resolve turns --from (a run record / status file, or a sink ref) into a
// locator and, when known, the expected seal info.
func resolve(from string, sink plugin.Sink, typ, sinkName string) (plugin.Locator, *plugin.SealInfo, error) {
	if strings.HasSuffix(from, ".json") {
		b, err := os.ReadFile(from)
		if err != nil {
			return plugin.Locator{}, nil, err
		}
		var rec plugin.RunRecord
		if err := json.Unmarshal(b, &rec); err != nil || rec.Version != 1 {
			return plugin.Locator{}, nil, fmt.Errorf("%s is not a sealpost run record", from)
		}
		var pick *plugin.Locator
		for _, s := range rec.Sinks {
			if s.Locator == nil || s.State != plugin.SinkSucceeded {
				continue
			}
			if (sinkName != "" && s.Name == sinkName) || (sinkName == "" && s.Locator.Type == typ) {
				pick = s.Locator
				break
			}
		}
		if pick == nil {
			return plugin.Locator{}, nil, fmt.Errorf("%s has no succeeded %q sink entry", from, typ)
		}
		return *pick, rec.Seal, nil
	}
	rp, ok := sink.(plugin.RefParser)
	if !ok {
		return plugin.Locator{}, nil, fmt.Errorf("sink type %q cannot parse references; pass a run record with --from", typ)
	}
	loc, err := rp.ParseRef(from)
	return loc, nil, err
}

type fromFlags struct {
	sinkFlags
	from string
}

func prepare(fs *flag.FlagSet, f *fromFlags, args []string) error {
	f.register(fs)
	fs.StringVar(&f.from, "from", "", "sink reference, or a run record / status file (*.json)")
	return parse(fs, args)
}

func cmdVerify(args []string, stdout, stderr io.Writer) error {
	var f fromFlags
	fs := flag.NewFlagSet("verify", flag.ContinueOnError)
	fs.SetOutput(stderr)
	if err := prepare(fs, &f, args); err != nil {
		return err
	}
	if f.from == "" {
		return usageErr(stderr, "--from is required")
	}
	sink, typ, cleanup, err := f.build(stderr)
	if err != nil {
		return err
	}
	defer cleanup()
	ctx, stop := signalContext()
	defer stop()
	loc, want, err := resolve(f.from, sink, typ, f.sinkName)
	if err != nil {
		return err
	}
	sum, n, err := fetchHash(ctx, sink, loc)
	if err != nil {
		return err
	}
	if want != nil && (want.SHA256 != sum || want.Bytes != n) {
		return fmt.Errorf("sealed object does not match the run record: got %d bytes sha256 %s, record has %d bytes %s", n, sum, want.Bytes, want.SHA256)
	}
	note := ""
	if want == nil {
		note = " (no run record given: only the sink's own integrity check applied)"
	}
	fmt.Fprintf(stdout, "ok: %d bytes, sha256 %s%s\n", n, sum, note)
	return nil
}

func fetchHash(ctx context.Context, sink plugin.Sink, loc plugin.Locator) (string, int64, error) {
	rc, err := sink.Open(ctx, loc)
	if err != nil {
		return "", 0, err
	}
	defer rc.Close()
	h := sha256.New()
	n, err := io.Copy(h, rc)
	return hex.EncodeToString(h.Sum(nil)), n, err
}

func cmdRestore(args []string, stdout, stderr io.Writer) error {
	var f fromFlags
	fs := flag.NewFlagSet("restore", flag.ContinueOnError)
	fs.SetOutput(stderr)
	identity := fs.String("identity", "", "age identity file (private key)")
	out := fs.String("out", "", "output directory (must not exist)")
	if err := prepare(fs, &f, args); err != nil {
		return err
	}
	if f.from == "" || *identity == "" || *out == "" {
		return usageErr(stderr, "--from, --identity and --out are required")
	}
	idf, err := os.Open(*identity)
	if err != nil {
		return err
	}
	ids, err := age.ParseIdentities(idf)
	idf.Close()
	if err != nil {
		return fmt.Errorf("identity: %w", err)
	}
	if _, err := os.Lstat(*out); err == nil {
		return fmt.Errorf("%s already exists", *out)
	}
	partial := filepath.Clean(*out) + ".partial"
	if _, err := os.Lstat(partial); err == nil {
		return fmt.Errorf("%s already exists (leftover of a failed restore?)", partial)
	}
	sink, typ, cleanup, err := f.build(stderr)
	if err != nil {
		return err
	}
	defer cleanup()
	ctx, stop := signalContext()
	defer stop()
	loc, want, err := resolve(f.from, sink, typ, f.sinkName)
	if err != nil {
		return err
	}
	rc, err := sink.Open(ctx, loc)
	if err != nil {
		return err
	}
	defer rc.Close()
	if err := os.Mkdir(partial, 0o700); err != nil {
		return err
	}
	ok := false
	defer func() {
		if !ok {
			_ = os.RemoveAll(partial)
		}
	}()
	h := sha256.New()
	cr := &countReader{r: io.TeeReader(rc, h)}
	res, err := seal.Unseal(cr, ids, partial)
	if err != nil {
		return err
	}
	if _, err := io.Copy(io.Discard, cr); err != nil {
		return err
	}
	if want != nil && (want.SHA256 != hex.EncodeToString(h.Sum(nil)) || want.Bytes != cr.n) {
		return errors.New("sealed object does not match the run record")
	}
	if err := os.Rename(partial, *out); err != nil {
		return err
	}
	ok = true
	fmt.Fprintf(stdout, "restored %d artifact(s) of %s/%s to %s\n", len(res.Seal.Artifacts), res.Seal.Job, res.Seal.Run, *out)
	return nil
}

type countReader struct {
	r io.Reader
	n int64
}

func (c *countReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}
