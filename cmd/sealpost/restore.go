package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"filippo.io/age"
	"github.com/spf13/cobra"

	"github.com/a-jay98/sealpost/internal/config"
	"github.com/a-jay98/sealpost/internal/seal"
	"github.com/a-jay98/sealpost/plugin"
)

type sinkFlags struct {
	config, sinkName, sinkType string
	sets                       []string
}

func (s *sinkFlags) register(cmd *cobra.Command) {
	fs := cmd.Flags()
	fs.StringVar(&s.config, "config", os.Getenv("SEALPOST_CONFIG"), "config file to take the sink from (with --sink-name)")
	fs.StringVar(&s.sinkName, "sink-name", "", "name of a sink in --config")
	fs.StringVar(&s.sinkType, "sink", "", "sink type, built from --set settings (no config needed)")
	fs.StringArrayVar(&s.sets, "set", nil, "sink setting key=value (repeatable; a value that parses as non-string JSON such as 123 or true is typed, write \"123\" with quotes to force a string)")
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

type fromFlags struct {
	sinkFlags
	from string
}

func (f *fromFlags) register(cmd *cobra.Command) {
	f.sinkFlags.register(cmd)
	cmd.Flags().StringVar(&f.from, "from", "", "what to fetch: a downloaded backup or index file, a run record / status file (*.json), or a sink reference; may also be given without the flag")
}

// args takes what to fetch from the argument or from --from.
func (f *fromFlags) args(_ *cobra.Command, args []string) error {
	if len(args) > 1 || (len(args) == 1 && f.from != "") {
		return usageError("give exactly one thing to fetch")
	}
	if len(args) == 1 {
		f.from = args[0]
	}
	if f.from == "" {
		return usageError("a backup file, index file, run record or --from is required")
	}
	return nil
}

// target is what --from points at.
type target struct {
	want *plugin.SealInfo // from a run record
	open func(context.Context) (io.ReadCloser, error)
}

// resolve works out what --from is. cleanup is never nil.
func (f *fromFlags) resolve(stderr io.Writer) (t *target, cleanup func(), err error) {
	cleanup = func() {}
	if f.sinkType == "" && f.sinkName == "" {
		if ok, err := isAgeFile(f.from); err != nil {
			return nil, cleanup, err
		} else if ok {
			return &target{open: func(context.Context) (io.ReadCloser, error) { return os.Open(f.from) }}, cleanup, nil
		}
	}
	var raw []byte
	if strings.HasSuffix(f.from, ".json") {
		if raw, err = os.ReadFile(f.from); err != nil {
			return nil, cleanup, err
		}
		idx, err := plugin.ParseIndex(raw)
		if err != nil {
			return nil, cleanup, fmt.Errorf("%s: %w", f.from, err)
		}
		if idx != nil {
			return f.resolveIndex(idx, stderr)
		}
	}
	sink, typ, cl, err := f.build(stderr)
	if err != nil {
		return nil, cleanup, err
	}
	cleanup = cl
	if raw == nil {
		rp, ok := sink.(plugin.RefParser)
		if !ok {
			return nil, cleanup, fmt.Errorf("sink type %q cannot parse references; pass a run record", typ)
		}
		loc, err := rp.ParseRef(f.from)
		if err != nil {
			return nil, cleanup, err
		}
		return &target{open: func(ctx context.Context) (io.ReadCloser, error) { return sink.Open(ctx, loc) }}, cleanup, nil
	}
	var rec plugin.RunRecord
	if err := json.Unmarshal(raw, &rec); err != nil || rec.Version != 1 {
		return nil, cleanup, fmt.Errorf("%s is not a sealpost run record or index file", f.from)
	}
	for _, s := range rec.Sinks {
		if s.Locator == nil || s.State != plugin.SinkSucceeded {
			continue
		}
		if (f.sinkName != "" && s.Name == f.sinkName) || (f.sinkName == "" && s.Locator.Type == typ) {
			loc := *s.Locator
			return &target{want: rec.Seal,
				open: func(ctx context.Context) (io.ReadCloser, error) { return sink.Open(ctx, loc) }}, cleanup, nil
		}
	}
	return nil, cleanup, fmt.Errorf("%s has no succeeded %q sink entry", f.from, typ)
}

// isAgeFile reports whether path is a sealed object saved to disk. A path that
// does not exist is not an error: it may be a sink reference.
func isAgeFile(path string) (bool, error) {
	fi, err := os.Stat(path)
	if err != nil || !fi.Mode().IsRegular() {
		return false, nil
	}
	fd, err := os.Open(path)
	if err != nil {
		return false, err
	}
	defer fd.Close()
	const magic = "age-encryption.org/v1\n"
	b := make([]byte, len(magic))
	n, _ := io.ReadFull(fd, b)
	return string(b[:n]) == magic, nil
}

// resolveIndex restores from the files next to a downloaded index. The sink is
// only contacted when some are missing and settings for it were given.
func (f *fromFlags) resolveIndex(idx *plugin.IndexFile, stderr io.Writer) (*target, func(), error) {
	cleanup := func() {}
	var sink plugin.Sink
	if f.sinkType != "" || f.sinkName != "" || len(f.sets) > 0 {
		if f.sinkType == "" && f.sinkName == "" {
			f.sinkType = idx.Locator.Type
		}
		s, _, cl, err := f.build(stderr)
		if err != nil {
			return nil, cleanup, err
		}
		sink, cleanup = s, cl
	}
	return &target{open: func(ctx context.Context) (io.ReadCloser, error) {
		rc, err := idx.OpenDir(ctx, filepath.Dir(f.from))
		var missing *plugin.MissingFilesError
		if !errors.As(err, &missing) {
			return rc, err
		}
		if sink == nil {
			return nil, fmt.Errorf("%w\nsave them next to the index file, or give the %s sink's settings with --set key=value to fetch them", err, idx.Locator.Type)
		}
		return sink.Open(ctx, idx.Locator)
	}}, cleanup, nil
}

func newVerify() *cobra.Command {
	var f fromFlags
	cmd := &cobra.Command{
		Use:   "verify [flags] <file or reference>",
		Short: "Fetch a sealed run and check its hashes (no key needed)",
		Args:  f.args,
		RunE: runE(func(cmd *cobra.Command, _ []string) error {
			return verify(&f, cmd.OutOrStdout(), cmd.ErrOrStderr())
		}),
	}
	f.register(cmd)
	return cmd
}

func verify(f *fromFlags, stdout, stderr io.Writer) error {
	t, cleanup, err := f.resolve(stderr)
	defer cleanup()
	if err != nil {
		return err
	}
	ctx, stop := signalContext()
	defer stop()
	sum, n, err := fetchHash(ctx, t)
	if err != nil {
		return err
	}
	want := t.want
	if want != nil && (want.SHA256 != sum || want.Bytes != n) {
		return fmt.Errorf("sealed object does not match the run record: got %d bytes sha256 %s, record has %d bytes %s", n, sum, want.Bytes, want.SHA256)
	}
	note := ""
	if want == nil {
		note = " (no run record given: compare the sha256 with the one published with the backup)"
	}
	fmt.Fprintf(stdout, "ok: %d bytes, sha256 %s%s\n", n, sum, note)
	return nil
}

func fetchHash(ctx context.Context, t *target) (string, int64, error) {
	rc, err := t.open(ctx)
	if err != nil {
		return "", 0, err
	}
	defer rc.Close()
	h := sha256.New()
	n, err := io.Copy(h, rc)
	return hex.EncodeToString(h.Sum(nil)), n, err
}

func newRestore() *cobra.Command {
	var f fromFlags
	var identity, out string
	cmd := &cobra.Command{
		Use:   "restore [flags] --identity KEY_FILE <file or reference>",
		Short: "Fetch, decrypt and unpack a sealed run",
		Args:  f.args,
		RunE: runE(func(cmd *cobra.Command, _ []string) error {
			if identity == "" { // given, but empty
				return usageError("--identity is required")
			}
			return restore(&f, identity, out, cmd.OutOrStdout(), cmd.ErrOrStderr())
		}),
	}
	f.register(cmd)
	cmd.Flags().StringVar(&identity, "identity", "", "age identity file (private key), required")
	cmd.Flags().StringVar(&out, "out", "", "output directory, must not exist (default ./<job>-<run>)")
	_ = cmd.MarkFlagRequired("identity") // fails only for an undefined flag
	return cmd
}

func restore(f *fromFlags, identity, out string, stdout, stderr io.Writer) error {
	idf, err := os.Open(identity)
	if err != nil {
		return err
	}
	ids, err := age.ParseIdentities(idf)
	idf.Close()
	if err != nil {
		return fmt.Errorf("identity: %w", err)
	}
	t, cleanup, err := f.resolve(stderr)
	defer cleanup()
	if err != nil {
		return err
	}
	partial := ""
	if out != "" {
		if err := absent(out); err != nil {
			return err
		}
		partial = filepath.Clean(out) + ".partial"
		if err := absent(partial); err != nil {
			return fmt.Errorf("%w (leftover of a failed restore?)", err)
		}
	}
	ctx, stop := signalContext()
	defer stop()
	rc, err := t.open(ctx)
	if err != nil {
		return err
	}
	defer rc.Close()
	if partial == "" { // the name is only known once the archive is open
		partial, err = os.MkdirTemp(".", ".sealpost-restore-")
	} else {
		err = os.Mkdir(partial, 0o700)
	}
	if err != nil {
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
	if want := t.want; want != nil && (want.SHA256 != hex.EncodeToString(h.Sum(nil)) || want.Bytes != cr.n) {
		return errors.New("sealed object does not match the run record")
	}
	if out == "" {
		if out, err = outName(res.Seal.Job, res.Seal.Run); err != nil {
			return err
		}
		if err := absent(out); err != nil {
			return fmt.Errorf("%w: choose another directory with --out", err)
		}
	}
	if err := os.Rename(partial, out); err != nil {
		return err
	}
	ok = true
	fmt.Fprintf(stdout, "restored %d artifact(s) of %s/%s to %s\n", len(res.Seal.Artifacts), res.Seal.Job, res.Seal.Run, out)
	return nil
}

func absent(path string) error {
	if _, err := os.Lstat(path); err == nil {
		return fmt.Errorf("%s already exists", path)
	}
	return nil
}

// outName is the default output directory. The names come from the archive, so
// they must not point outside the working directory.
func outName(job, run string) (string, error) {
	name := job + "-" + run
	if job == "" || run == "" || strings.ContainsAny(name, `/\`) || strings.HasPrefix(name, ".") {
		return "", fmt.Errorf("the archive has no usable job and run name (%q, %q): --out is required", job, run)
	}
	return name, nil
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
